
// Result Management System - Spark + Kafka + Hadoop Example Code

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.streaming.StreamingQuery;

public class ResultProcessingApp {
    public static void main(String[] args) throws Exception {
        SparkSession spark = SparkSession.builder()
                .appName("University Result Management System")
                .getOrCreate();

        Dataset<Row> kafkaStream = spark.readStream()
                .format("kafka")
                .option("kafka.bootstrap.servers", "localhost:9092")
                .option("subscribe", "results_topic")
                .load();

        Dataset<Row> processed = kafkaStream.selectExpr("CAST(value AS STRING) as raw")
                .filter("raw IS NOT NULL");

        StreamingQuery query = processed.writeStream()
                .format("parquet")
                .option("path", "hdfs://namenode:9000/results/processed")
                .option("checkpointLocation", "hdfs://namenode:9000/checkpoints/results")
                .start();

        query.awaitTermination();
    }
}
