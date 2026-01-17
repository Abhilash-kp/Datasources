package com.example.spark.postgres;

import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.connector.read.InputPartition;
import org.apache.spark.sql.connector.read.PartitionReader;
import org.apache.spark.sql.connector.read.PartitionReaderFactory;
import org.apache.spark.sql.types.StructType;

import java.io.Serializable;
import java.sql.Connection;
import java.sql.DriverManager;

public class PostgresPartitionReaderFactory
        implements PartitionReaderFactory, Serializable {

    private final StructType schema;
    private final String host;
    private final String port;
    private final String database;
    private final String user;
    private final String password;
    private final String table;

    public PostgresPartitionReaderFactory(
            StructType schema,
            String host,
            String port,
            String database,
            String user,
            String password,
            String table) {

        this.schema = schema;
        this.host = host;
        this.port = port;
        this.database = database;
        this.user = user;
        this.password = password;
        this.table = table;
    }

    @Override
    public PartitionReader<InternalRow> createReader(
            InputPartition partition) {

        try {
            String url =
                    "jdbc:postgresql://" + host + ":" + port + "/" + database;

            Connection conn =
                    DriverManager.getConnection(url, user, password);

            String query = "SELECT * FROM " + table;

            return new PostgresPartitionReader(
                    schema,
                    conn,
                    query
            );

        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }
}
