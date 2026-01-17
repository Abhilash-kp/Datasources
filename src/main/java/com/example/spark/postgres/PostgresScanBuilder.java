package com.example.spark.postgres;

import org.apache.spark.sql.connector.read.Scan;
import org.apache.spark.sql.connector.read.ScanBuilder;
import org.apache.spark.sql.util.CaseInsensitiveStringMap;
import org.apache.spark.sql.types.StructType;

public class PostgresScanBuilder implements ScanBuilder {

    private final StructType schema;
    private final CaseInsensitiveStringMap options;

    public PostgresScanBuilder(
            StructType schema,
            CaseInsensitiveStringMap options) {

        this.schema = schema;
        this.options = options;
    }

    @Override
    public Scan build() {
        return new PostgresScan(schema, options);
    }
}
