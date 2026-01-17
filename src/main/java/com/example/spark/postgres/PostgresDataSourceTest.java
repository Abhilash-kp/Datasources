package com.example.spark.postgres;

import org.apache.spark.sql.SparkSession;

public class PostgresDataSourceTest {

    public static void main(String[] args) {

        SparkSession spark = SparkSession.builder()
                .appName("Postgres V2 Test")
                .master("local[*]")
                .getOrCreate();

        spark.read()
                .format("com.example.spark.postgres.PostgresDataSource")
                .option("host", "localhost")
                .option("port", "5432")
                .option("database", "testdb")
                .option("user", "postgres")
                .option("password", "admin@123")
                .option("table", "users")
                .load()
                .show(false);

        spark.stop();
    }
}
