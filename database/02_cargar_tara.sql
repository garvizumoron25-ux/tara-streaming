TRUNCATE TABLE vehiculos_tara RESTART IDENTITY;

COPY vehiculos_tara (
    cu_vehiculo,
    vehiculo,
    transportista,
    tara_kg
)
FROM '/data/tara_maestra.csv'
WITH (
    FORMAT csv,
    HEADER true,
    DELIMITER ';',
    ENCODING 'WIN1252'
);

UPDATE vehiculos_tara
SET activo = TRUE;
