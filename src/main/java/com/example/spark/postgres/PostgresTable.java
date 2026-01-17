package com.example.spark.postgres;

import org.apache.spark.sql.connector.catalog.Table;
import org.apache.spark.sql.connector.catalog.SupportsRead;
import org.apache.spark.sql.connector.catalog.TableCapability;
import org.apache.spark.sql.connector.read.ScanBuilder;
import org.apache.spark.sql.types.StructType;

import java.util.EnumSet;
import java.util.Map;
import java.util.Set;

public class PostgresTable implements Table, SupportsRead {

    private final StructType schema;
    private final Map<String, String> options;

    public PostgresTable(StructType schema, Map<String, String> options) {
        this.schema = schema;
        this.options = options;
    }

    @Override
    public String name() {
        return "postgres_table";
    }

    @Override
    public StructType schema() {
        return schema;
    }

    @Override
    public Set<TableCapability> capabilities() {
        // Minimal required capability
        return EnumSet.of(TableCapability.BATCH_READ);
    }

    @Override
    public ScanBuilder newScanBuilder(
            org.apache.spark.sql.util.CaseInsensitiveStringMap options) {
        return new PostgresScanBuilder(schema, options);
    }
}
