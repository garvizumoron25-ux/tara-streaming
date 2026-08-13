package com.tara.streaming;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.time.Instant;
import java.util.Properties;

public final class TaraStreamingJob {

    private TaraStreamingJob() {
    }

    public static void main(String[] args) throws Exception {

        String kafkaBootstrap = env(
                "KAFKA_BOOTSTRAP_SERVERS",
                "kafka:9092"
        );

        String inputTopic = env(
                "KAFKA_INPUT_TOPIC",
                "tara-events"
        );

        String outputTopic = env(
                "KAFKA_OUTPUT_TOPIC",
                "tara-results"
        );

        double toleranceKg = Double.parseDouble(
                env("TOLERANCIA_TARA_KG", "200")
        );

        String postgresHost = env(
                "POSTGRES_HOST",
                "postgres"
        );

        String postgresPort = env(
                "POSTGRES_PORT",
                "5432"
        );

        String postgresDb = env(
                "POSTGRES_DB",
                "tara_stream"
        );

        String postgresUser = env(
                "POSTGRES_USER",
                "tara"
        );

        String postgresPassword = env(
                "POSTGRES_PASSWORD",
                "tara_pass"
        );

        String jdbcUrl =
                "jdbc:postgresql://"
                        + postgresHost
                        + ":"
                        + postgresPort
                        + "/"
                        + postgresDb;

        StreamExecutionEnvironment env =
                StreamExecutionEnvironment.getExecutionEnvironment();

        env.setParallelism(1);

        env.enableCheckpointing(10000L);

        KafkaSource<String> source =
                KafkaSource.<String>builder()
                        .setBootstrapServers(kafkaBootstrap)
                        .setTopics(inputTopic)
                        .setGroupId("tara-flink-consumer")
                        .setStartingOffsets(
                                OffsetsInitializer.committedOffsets(
                                        OffsetResetStrategy.EARLIEST
                                )
                        )
                        .setValueOnlyDeserializer(
                                new SimpleStringSchema()
                        )
                        .build();

        DataStream<String> input =
                env.fromSource(
                        source,
                        WatermarkStrategy.noWatermarks(),
                        "Kafka tara-events"
                );

        DataStream<String> results =
                input.map(
                        new TaraProcessor(
                                jdbcUrl,
                                postgresUser,
                                postgresPassword,
                                toleranceKg
                        )
                )
                .returns(TypeInformation.of(String.class))
                .name("Comparar tara con PostgreSQL");

        KafkaSink<String> sink =
                KafkaSink.<String>builder()
                        .setBootstrapServers(kafkaBootstrap)
                        .setRecordSerializer(
                                KafkaRecordSerializationSchema
                                        .builder()
                                        .setTopic(outputTopic)
                                        .setValueSerializationSchema(
                                                new SimpleStringSchema()
                                        )
                                        .build()
                        )
                        .build();

        results
                .sinkTo(sink)
                .name("Kafka tara-results");

        results.print("[TARA-FLINK]");

        env.execute("Tara Streaming - Control de Tara");
    }

    private static String env(
            String name,
            String defaultValue
    ) {
        String value = System.getenv(name);

        if (value == null || value.isBlank()) {
            return defaultValue;
        }

        return value;
    }

    public static final class TaraProcessor
            implements MapFunction<String, String> {

        private final String jdbcUrl;
        private final String user;
        private final String password;
        private final double toleranceKg;

        private transient ObjectMapper mapper;

        public TaraProcessor(
                String jdbcUrl,
                String user,
                String password,
                double toleranceKg
        ) {
            this.jdbcUrl = jdbcUrl;
            this.user = user;
            this.password = password;
            this.toleranceKg = toleranceKg;
        }

        @Override
        public String map(String value) {

            if (mapper == null) {
                mapper = new ObjectMapper();
            }

            try {

                JsonNode event =
                        mapper.readTree(value);

                String eventId =
                        requiredText(event, "event_id");

                String vehiculo =
                        requiredText(event, "vehiculo");

                double taraDetectada =
                        requiredNumber(
                                event,
                                "tara_detectada_kg"
                        );

                String eventTime =
                        requiredText(event, "event_time");

                TaraMaster master =
                        consultarTara(vehiculo);

                if (master == null) {

                    return mapper.createObjectNode()
                            .put("event_id", eventId)
                            .put("event_time", eventTime)
                            .put("vehiculo", vehiculo)
                            .put("tara_detectada_kg", taraDetectada)
                            .putNull("tara_registrada_kg")
                            .putNull("diferencia_kg")
                            .put("resultado", "ALERTA")
                            .put("motivo", "Vehículo no registrado")
                            .put("alerta", "Vehículo no registrado")
                            .put(
                                    "procesado_at",
                                    Instant.now().toString()
                            )
                            .toString();
                }

                double taraRegistrada =
                        master.taraKg;

                double diferencia =
                        taraDetectada - taraRegistrada;

                String resultado;
                String motivo;

                if (taraDetectada < taraRegistrada) {

                    resultado = "ALERTA";
                    motivo = "Tara peso menor";

                } else if (taraDetectada > taraRegistrada + toleranceKg) {

                    resultado = "ALERTA";
                    motivo = "Tara peso mayor";

                } else {

                    resultado = "NORMAL";
                    motivo = "Dentro del margen permitido";
                }

                return mapper.createObjectNode()
                        .put("event_id", eventId)
                        .put("event_time", eventTime)
                        .put("vehiculo", vehiculo)
                        .put("tipo_vehiculo",
                                event.path("tipo_vehiculo").asText(""))
                        .put("transportista",
                                master.transportista)
                        .put(
                                "tara_registrada_kg",
                                taraRegistrada
                        )
                        .put(
                                "tara_detectada_kg",
                                taraDetectada
                        )
                        .put(
                                "diferencia_kg",
                                diferencia
                        )
                        .put(
                                "tolerancia_kg",
                                toleranceKg
                        )
                        .put(
                                "resultado",
                                resultado
                        )
                        .put(
                                "motivo",
                                motivo
                        )
                        .put(
                                "alerta",
                                resultado.equals("ALERTA")
                                        ? motivo
                                        : ""
                        )
                        .put(
                                "procesado_at",
                                Instant.now().toString()
                        )
                        .toString();

            } catch (Exception e) {

                try {

                    return mapper.createObjectNode()
                            .put(
                                    "resultado",
                                    "ALERTA"
                            )
                            .put(
                                    "motivo",
                                    "Evento inválido: "
                                            + e.getMessage()
                            )
                            .put(
                                    "alerta",
                                    "Error de procesamiento"
                            )
                            .put(
                                    "procesado_at",
                                    Instant.now().toString()
                            )
                            .toString();

                } catch (Exception ignored) {

                    return "{\"resultado\":\"ALERTA\","
                            + "\"motivo\":\"Error de procesamiento\"}";
                }
            }
        }

        private TaraMaster consultarTara(
                String vehiculo
        ) throws Exception {

            String sql =
                    "SELECT vehiculo, transportista, tara_kg "
                            + "FROM vehiculos_tara "
                            + "WHERE vehiculo = ? "
                            + "AND activo = TRUE";

            try (
                    Connection connection =
                            DriverManager.getConnection(
                                    jdbcUrl,
                                    user,
                                    password
                            );

                    PreparedStatement statement =
                            connection.prepareStatement(sql)
            ) {

                statement.setString(
                        1,
                        vehiculo
                );

                try (
                        ResultSet rs =
                                statement.executeQuery()
                ) {

                    if (!rs.next()) {
                        return null;
                    }

                    return new TaraMaster(
                            rs.getString("vehiculo"),
                            rs.getString("transportista"),
                            rs.getDouble("tara_kg")
                    );
                }
            }
        }

        private static String requiredText(
                JsonNode node,
                String field
        ) {

            JsonNode value =
                    node.get(field);

            if (
                    value == null
                            || !value.isTextual()
                            || value.asText().isBlank()
            ) {

                throw new IllegalArgumentException(
                        "Campo de texto requerido: "
                                + field
                );
            }

            return value.asText();
        }

        private static double requiredNumber(
                JsonNode node,
                String field
        ) {

            JsonNode value =
                    node.get(field);

            if (
                    value == null
                            || !value.isNumber()
            ) {

                throw new IllegalArgumentException(
                        "Campo numérico requerido: "
                                + field
                );
            }

            return value.asDouble();
        }
    }

    public static final class TaraMaster {

        final String vehiculo;
        final String transportista;
        final double taraKg;

        TaraMaster(
                String vehiculo,
                String transportista,
                double taraKg
        ) {
            this.vehiculo = vehiculo;
            this.transportista = transportista;
            this.taraKg = taraKg;
        }
    }
}
