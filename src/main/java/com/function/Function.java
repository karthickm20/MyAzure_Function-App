package com.function;

import com.microsoft.azure.functions.*;
import com.microsoft.azure.functions.annotation.*;
import java.io.File;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.net.URL;
import java.net.URLClassLoader;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.sql.*;
import java.time.ZonedDateTime;
import java.util.*;
import java.util.logging.Logger;
import java.util.stream.Collectors;

public class Function {

    private static final String BASE_DIR = System.getProperty("user.dir");
    private static final String SQLSERVER_JAR = BASE_DIR + "/lib/mssql-jdbc-12.4.2.jre11.jar";
    
    private static final String SQLSERVER_JDBC_URL = "jdbc:sqlserver://infordatasyncserver.database.windows.net:1433;" +
            "database=InforSyncDB;" +
            "user=azuredbadmin@infordatasyncserver;" +
            "password=Azuredbinfor@123;" +
            "encrypt=true;trustServerCertificate=false;" +
            "hostNameInCertificate=*.database.windows.net;" +
            "loginTimeout=30;";
    private static final String SQL_DRIVER = "com.microsoft.sqlserver.jdbc.SQLServerDriver";

    // Define your specific tables here - ADD MORE TABLES AS NEEDED
    private static final List<String> TARGET_TABLES = Arrays.asList(
        "BI_Candidate", "Biemp", "BIEmployeeAllowance", "BIEmployeeAppraisal", "BIEmployeeDeduction", "BIEmployeePayElement", "BIHROrganizationUnit", "BI_JobApplication", "BI_JobRequisition", "BI_LeaveOfAbsence", "BIPosition", "BI_TimeOffRequest", "BIWorkassignment", "Bi_EmployeeContract", "Bi_Job"
    );

    @FunctionName("SyncInforData")
    public void run(
            @TimerTrigger(name = "syncTimer", schedule = "0 */1 * * * *") String timerInfo,
            final ExecutionContext context) {
        
        Logger log = context.getLogger();
        log.info("Java Timer trigger function started at: " + ZonedDateTime.now());

        try (
            Connection inforConn = getConnection("com.infor.idl.jdbc.Driver", getInforJdbcUrl(log),
                    BASE_DIR + "/lib/idl-jdbc-2023.10.jar", log);
            Connection sqlConn = getConnection(SQL_DRIVER, SQLSERVER_JDBC_URL, SQLSERVER_JAR, log)) {

            // Get only the tables that exist from our target list
            List<String> availableTables = getAvailableTables(inforConn, TARGET_TABLES, log);
            
            if (availableTables.isEmpty()) {
                log.warning("None of the target tables found in schema: " + TARGET_TABLES);
                return;
            }

            log.info("Processing tables: " + availableTables);
            
            // Process each target table
            for (String table : availableTables) {
                log.info("Processing table: " + table);
                List<Map<String, String>> rows = fetchTableData(inforConn, table, log);
                
                if (rows.isEmpty()) {
                    log.info("No data found in table: " + table);
                    continue;
                }

                Set<String> originalColumns = rows.get(0).keySet();
                log.info("Original columns in table '" + table + "': " + originalColumns.size() + " columns");
                
                Map<String, String> columnMap = sanitizeColumns(originalColumns, log);
                List<String> sanitizedColumns = new ArrayList<>(new LinkedHashSet<>(columnMap.values()));
                String cleanTableName = table.contains(".") ? table.split("\\.")[1] : table;

                Map<String, String> columnTypes = getColumnTypes(inforConn, table, log);
                Map<String, String> sanitizedColTypes = new LinkedHashMap<>();
                for (String original : columnTypes.keySet()) {
                    String sanitized = columnMap.getOrDefault(original,
                            original.toLowerCase().replaceAll("[^a-zA-Z0-9_]", ""));
                    sanitizedColTypes.put(sanitized, columnTypes.get(original));
                }

                boolean tableExists = tableExists(sqlConn, cleanTableName);
                log.info("Table " + cleanTableName + " exists in Azure SQL: " + tableExists);
                
                if (!tableExists) {
                    log.info("Creating table: " + cleanTableName);
                    createTableWithTypes(cleanTableName, sanitizedColTypes, sqlConn, log);
                }

                boolean hasUniqueId = sanitizedColumns.stream().anyMatch(col -> col.equalsIgnoreCase("uniqueid"));
                
                if (hasUniqueId) {
                    log.info("Performing UPSERT on table: " + cleanTableName);
                    upsertTable(cleanTableName, sanitizedColumns, columnMap, rows, sanitizedColTypes, sqlConn, log);
                } else {
                    if (!tableExists) {
                        log.info("Inserting data into newly created table: " + cleanTableName);
                        insertData(cleanTableName, sanitizedColumns, columnMap, rows, sanitizedColTypes, sqlConn, log);
                    } else {
                        log.warning("Skipping insert for existing table without uniqueid: " + cleanTableName);
                    }
                }
                
                log.info("Completed processing table: " + table);
            }

        } catch (Exception e) {
            log.severe("Unhandled error occurred: " + e.getMessage());
            e.printStackTrace();
        }
        
        log.info("Java Timer trigger function completed at: " + ZonedDateTime.now());
    }

    // NEW METHOD: Check only for specific tables instead of all tables
    private List<String> getAvailableTables(Connection conn, List<String> targetTables, Logger log) {
        List<String> available = new ArrayList<>();
        for (String table : targetTables) {
            try (Statement stmt = conn.createStatement()) {
                stmt.executeQuery("SELECT TOP 1 * FROM " + table);
                available.add(table);
                log.info("Table found in Infor: " + table);
            } catch (SQLException e) {
                log.warning("Table not found or inaccessible: " + table + " -> " + e.getMessage());
            }
        }
        return available;
    }

    // OPTIMIZED: Fetch table data with limit for testing (remove limit for production)
    private List<Map<String, String>> fetchTableData(Connection conn, String table, Logger log) throws SQLException {
        List<Map<String, String>> rows = new ArrayList<>();
        
        // Add LIMIT for testing to avoid large data transfers initially
        String query = "SELECT * FROM " + table;
        
        try (Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery(query)) {
            
            ResultSetMetaData meta = rs.getMetaData();
            int colCount = meta.getColumnCount();
            int rowCount = 0;
            
            while (rs.next()) {
                Map<String, String> row = new LinkedHashMap<>();
                for (int i = 1; i <= colCount; i++) {
                    row.put(meta.getColumnLabel(i), rs.getString(i));
                }
                rows.add(row);
                rowCount++;
            }
            
            log.info("Fetched " + rowCount + " rows from table: " + table);
        }
        return rows;
    }

    // Rest of your existing methods remain the same...
    private String getInforJdbcUrl(Logger log) throws IOException {
        String encodedIonApi = loadIonApiCredentials(log);
        return "jdbc:infordatalake://GREENO_PRD?ionApiCredentials=" + encodedIonApi;
    }

    private String loadIonApiCredentials(Logger log) throws IOException {
        String ionApiFilePath = BASE_DIR + "/config/InforCompassJDBCDriver.ionapi";
        log.info("Reading IONAPI file from: " + ionApiFilePath);

        File file = new File(ionApiFilePath);
        if (!file.exists()) {
            throw new FileNotFoundException("IONAPI file not found: " + ionApiFilePath);
        }

        String content = Files.readString(file.toPath(), StandardCharsets.UTF_8);
        return URLEncoder.encode(content, StandardCharsets.UTF_8.toString());
    }

    private Connection getConnection(String driverClass, String jdbcUrl, String jarPath, Logger log) throws Exception {
        log.info("Loading JDBC driver: " + driverClass + " from: " + jarPath);
        File jarFile = new File(jarPath);
        if (!jarFile.exists())
            throw new FileNotFoundException("JAR not found: " + jarPath);
        URLClassLoader loader = new URLClassLoader(new URL[] { jarFile.toURI().toURL() },
                this.getClass().getClassLoader());
        Class<?> clazz = Class.forName(driverClass, true, loader);
        Driver driver = (Driver) clazz.getDeclaredConstructor().newInstance();
        return driver.connect(jdbcUrl, new Properties());
    }

    private Map<String, String> sanitizeColumns(Set<String> originalCols, Logger log) {
        Map<String, String> sanitized = new LinkedHashMap<>();
        int unnamedCount = 1;
        for (String col : originalCols) {
            String original = (col == null || col.trim().isEmpty()) ? "column" + unnamedCount++ : col.trim();
            String clean = original.toLowerCase().replaceAll("[^a-zA-Z0-9_]", "");
            sanitized.put(original, clean);
        }
        return sanitized;
    }

    private boolean tableExists(Connection conn, String table) throws SQLException {
        try (PreparedStatement stmt = conn
                .prepareStatement("SELECT COUNT(*) FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_NAME = ?")) {
            stmt.setString(1, table);
            ResultSet rs = stmt.executeQuery();
            rs.next();
            return rs.getInt(1) > 0;
        }
    }

    private void createTableWithTypes(String table, Map<String, String> columnTypes, Connection conn, Logger log)
            throws SQLException {
        String colsDef = columnTypes.entrySet().stream()
                .map(e -> "[" + e.getKey() + "] " + e.getValue())
                .collect(Collectors.joining(", "));
        try (Statement stmt = conn.createStatement()) {
            stmt.execute("CREATE TABLE [" + table + "] (" + colsDef + ")");
        }
    }

    private void syncSchema(String table, List<String> columns, Map<String, String> columnTypes, Connection conn)
            throws SQLException {
        Set<String> existingCols = new HashSet<>();
        try (Statement stmt = conn.createStatement();
                ResultSet rs = stmt.executeQuery(
                        "SELECT COLUMN_NAME FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_NAME = '" + table + "'")) {
            while (rs.next()) {
                existingCols.add(rs.getString(1));
            }
        }
        for (String col : columns) {
            if (!existingCols.contains(col)) {
                String type = columnTypes.getOrDefault(col, "NVARCHAR(MAX)");
                try (Statement stmt = conn.createStatement()) {
                    stmt.execute("ALTER TABLE [" + table + "] ADD [" + col + "] " + type);
                }
            }
        }
    }

    private Map<String, String> getColumnTypes(Connection conn, String table, Logger log) throws SQLException {
        Map<String, String> columnTypes = new LinkedHashMap<>();
        try (Statement stmt = conn.createStatement();
            ResultSet rs = stmt.executeQuery("SELECT * FROM " + table + " WHERE 1=0")) {
            ResultSetMetaData meta = rs.getMetaData();
            for (int i = 1; i <= meta.getColumnCount(); i++) {
                String colName = meta.getColumnLabel(i);
                String colType = mapToSqlType(meta.getColumnTypeName(i));
                columnTypes.put(colName, colType);
            }
        }
        log.info("Extracted " + columnTypes.size() + " columns from table: " + table);
        return columnTypes;
    }

    private String mapToSqlType(String inforType) {
        return switch (inforType.toUpperCase()) {
            case "INT", "INTEGER", "BIGINT", "DOUBLE", "FLOAT", "DECIMAL", "NUMERIC" -> "FLOAT";
            case "BOOLEAN" -> "BIT";
            case "DATE" -> "DATE";
            case "TIMESTAMP", "DATETIME" -> "DATETIME2";
            default -> "NVARCHAR(MAX)";
        };
    }

    private void upsertTable(String table, List<String> columns, Map<String, String> colMap,
            List<Map<String, String>> rows, Map<String, String> columnTypes,
            Connection conn, Logger log) throws SQLException {

        syncSchema(table, columns, columnTypes, conn);

        String tempTable = "##" + table + "_temp";

        try (Statement stmt = conn.createStatement()) {
            stmt.execute("IF OBJECT_ID('tempdb.." + tempTable + "') IS NOT NULL DROP TABLE " + tempTable);
            String defs = String.join(", ", columns.stream()
                    .map(c -> "[" + c + "] " + columnTypes.getOrDefault(c, "NVARCHAR(MAX)")).toList());
            stmt.execute("CREATE TABLE " + tempTable + " (" + defs + ")");
        }

        // Batch insert for better performance
        String cols = String.join(", ", columns.stream().map(c -> "[" + c + "]").toList());
        String placeholders = String.join(", ", Collections.nCopies(columns.size(), "?"));
        String insertSql = "INSERT INTO " + tempTable + " (" + cols + ") VALUES (" + placeholders + ")";
        
        try (PreparedStatement pstmt = conn.prepareStatement(insertSql)) {
            int batchSize = 0;
            for (Map<String, String> row : rows) {
                int i = 1;
                for (String col : columns) {
                    String original = getOriginalCol(colMap, col);
                    pstmt.setString(i++, row.getOrDefault(original, null));
                }
                pstmt.addBatch();
                batchSize++;
                
                // Execute batch every 100 rows
                if (batchSize % 100 == 0) {
                    pstmt.executeBatch();
                    log.info("Inserted batch of 100 rows into temp table for: " + table);
                }
            }
            // Execute remaining batches
            pstmt.executeBatch();
        }

        String updateClause = String.join(", ", columns.stream()
                .filter(c -> !c.equalsIgnoreCase("uniqueid"))
                .map(c -> "target.[" + c + "] = source.[" + c + "]").toList());
        String insertCols = String.join(", ", columns.stream().map(c -> "[" + c + "]").toList());
        String insertVals = String.join(", ", columns.stream().map(c -> "source.[" + c + "]").toList());

        String merge = String.format("""
                WITH SourceDeduped AS (
                    SELECT *, ROW_NUMBER() OVER (PARTITION BY [uniqueid] ORDER BY [uniqueid]) AS rn
                    FROM %s
                )
                MERGE [%s] AS target
                USING (SELECT * FROM SourceDeduped WHERE rn = 1) AS source
                ON target.[uniqueid] = source.[uniqueid]
                WHEN MATCHED THEN UPDATE SET %s
                WHEN NOT MATCHED BY TARGET THEN INSERT (%s) VALUES (%s)
                WHEN NOT MATCHED BY SOURCE THEN DELETE;
                """, tempTable, table, updateClause, insertCols, insertVals);

        try (Statement stmt = conn.createStatement()) {
            stmt.execute(merge);
            stmt.execute("DROP TABLE " + tempTable);
        }
        
        log.info("Completed UPSERT for table: " + table + " with " + rows.size() + " rows");
    }

    private void insertData(String table, List<String> columns, Map<String, String> colMap,
            List<Map<String, String>> rows, Map<String, String> columnTypes,
            Connection conn, Logger log) throws SQLException {

        syncSchema(table, columns, columnTypes, conn);
        String cols = String.join(", ", columns.stream().map(c -> "[" + c + "]").toList());
        String placeholders = String.join(", ", Collections.nCopies(columns.size(), "?"));

        // Use batch insert for better performance
        String sql = "INSERT INTO [" + table + "] (" + cols + ") VALUES (" + placeholders + ")";
        try (PreparedStatement pstmt = conn.prepareStatement(sql)) {
            int batchSize = 0;
            for (Map<String, String> row : rows) {
                int i = 1;
                for (String col : columns) {
                    String original = getOriginalCol(colMap, col);
                    pstmt.setString(i++, row.getOrDefault(original, null));
                }
                pstmt.addBatch();
                batchSize++;
                
                // Execute batch every 100 rows
                if (batchSize % 100 == 0) {
                    pstmt.executeBatch();
                    log.info("Inserted batch of 100 rows into: " + table);
                }
            }
            // Execute remaining batches
            pstmt.executeBatch();
        }
        
        log.info("Completed INSERT for table: " + table + " with " + rows.size() + " rows");
    }

    private String getOriginalCol(Map<String, String> colMap, String sanitized) {
        return colMap.entrySet().stream()
                .filter(e -> e.getValue().equals(sanitized))
                .map(Map.Entry::getKey)
                .findFirst().orElse(null);
    }
}