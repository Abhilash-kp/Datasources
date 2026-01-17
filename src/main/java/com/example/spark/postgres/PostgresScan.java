package com.example.spark.postgres;

import org.apache.spark.sql.connector.read.Batch;
import org.apache.spark.sql.connector.read.InputPartition;
import org.apache.spark.sql.connector.read.PartitionReaderFactory;
import org.apache.spark.sql.connector.read.Scan;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.sql.util.CaseInsensitiveStringMap;

public class PostgresScan implements Scan, Batch {

    private final StructType schema;
    private final CaseInsensitiveStringMap options;

    public PostgresScan(
            StructType schema,
            CaseInsensitiveStringMap options) {
        this.schema = schema;
        this.options = options;
    }

    /* ========= Scan ========= */

    @Override
    public StructType readSchema() {
        return schema;
    }

    @Override
    public Batch toBatch() {
        return this;
    }

    /* ========= Batch ========= */

    @Override
    public InputPartition[] planInputPartitions() {
        // Single partition for now
        return new InputPartition[] {
                new PostgresInputPartition()
        };
    }

    @Override
    public PartitionReaderFactory createReaderFactory() {

        return new PostgresPartitionReaderFactory(
                schema,
                options.get("host"),
                options.get("port"),
                options.get("database"),
                options.get("user"),
                options.get("password"),
                options.get("table")
        );
    }
}
