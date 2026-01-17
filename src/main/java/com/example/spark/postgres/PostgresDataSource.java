package com.example.spark.postgres;

import org.apache.spark.sql.connector.catalog.Table;
import org.apache.spark.sql.connector.catalog.TableProvider;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.sql.util.CaseInsensitiveStringMap;

import java.util.Map;

public class PostgresDataSource implements TableProvider {

    @Override
    public StructType inferSchema(CaseInsensitiveStringMap options) {
        return PostgresSchemaReader.read(options);
    }

    @Override
    public Table getTable(
            StructType schema,
            org.apache.spark.sql.connector.expressions.Transform[] partitions,
            Map<String, String> properties) {

        return new PostgresTable(schema, properties);
    }
}
