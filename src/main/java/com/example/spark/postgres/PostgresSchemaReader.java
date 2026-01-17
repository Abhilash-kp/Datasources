package com.example.spark.postgres;

import org.apache.spark.sql.types.*;
import org.apache.spark.sql.util.CaseInsensitiveStringMap;

import java.sql.*;
import java.util.ArrayList;
import java.util.List;

public class PostgresSchemaReader {

    public static StructType read(CaseInsensitiveStringMap options) {

        List<StructField> fields = new ArrayList<>();

        String table = options.get("table");

        try {
            String url = "jdbc:postgresql://" +
                    options.get("host") + ":" +
                    options.get("port") + "/" +
                    options.get("database");

            Connection conn = DriverManager.getConnection(
                    url,
                    options.get("user"),
                    options.get("password")
            );

            PreparedStatement ps = conn.prepareStatement(
                    "SELECT column_name, data_type " +
                            "FROM information_schema.columns " +
                            "WHERE table_name = ? " +
                            "ORDER BY ordinal_position");

            ps.setString(1, table);

            ResultSet rs = ps.executeQuery();

            while (rs.next()) {
                fields.add(DataTypes.createStructField(
                        rs.getString(1),
                        DataTypes.StringType,
                        true
                ));
            }

            rs.close();
            conn.close();

        } catch (SQLException e) {
            throw new RuntimeException(e);
        }

        return DataTypes.createStructType(fields);
    }
}
