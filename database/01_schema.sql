CREATE TABLE IF NOT EXISTS vehiculos_tara (
    id BIGSERIAL PRIMARY KEY,
    cu_vehiculo VARCHAR(50) NOT NULL,
    vehiculo VARCHAR(50) NOT NULL UNIQUE,
    transportista VARCHAR(255) NOT NULL,
    tara_kg DOUBLE PRECISION NOT NULL,
    activo BOOLEAN NOT NULL DEFAULT TRUE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_vehiculos_tara_vehiculo
    ON vehiculos_tara (vehiculo);

CREATE INDEX IF NOT EXISTS idx_vehiculos_tara_activo
    ON vehiculos_tara (activo);
