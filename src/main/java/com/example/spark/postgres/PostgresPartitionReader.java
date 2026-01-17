package com.example.spark.postgres;

import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.catalyst.expressions.GenericInternalRow;
import org.apache.spark.sql.connector.read.PartitionReader;
import org.apache.spark.sql.types.*;
import org.apache.spark.unsafe.types.UTF8String;

import java.sql.*;

public class PostgresPartitionReader
        implements PartitionReader<InternalRow> {

    private final StructType schema;
    private final ResultSet rs;

    public PostgresPartitionReader(
            StructType schema,
            Connection conn,
            String query) throws SQLException {

        this.schema = schema;
        this.rs = conn.createStatement().executeQuery(query);
    }

    @Override
    public boolean next() {
        try {
            return rs.next();
        } catch (SQLException e) {
            throw new RuntimeException(e);
        }
    }

    @Override
    public InternalRow get() {
        Object[] values = new Object[schema.fields().length];

        try {
            for (int i = 0; i < values.length; i++) {
                DataType t = schema.fields()[i].dataType();

                if (rs.getObject(i + 1) == null) {
                    values[i] = null;
                } else if (t instanceof IntegerType) {
                    values[i] = rs.getInt(i + 1);
                } else if (t instanceof LongType) {
                    values[i] = rs.getLong(i + 1);
                } else if (t instanceof StringType) {
                    values[i] =
                            UTF8String.fromString(rs.getString(i + 1));
                } else {
                    values[i] =
                            UTF8String.fromString(rs.getString(i + 1));
                }
            }
        } catch (SQLException e) {
            throw new RuntimeException(e);
        }

        return new GenericInternalRow(values);
    }

    @Override
    public void close() {
        try {
            rs.close();
        } catch (SQLException ignored) {
        }
    }
}
