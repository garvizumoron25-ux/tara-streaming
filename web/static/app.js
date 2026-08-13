const $ = (id) => document.getElementById(id);

function esc(value) {
    return String(value ?? "").replace(
        /[&<>"']/g,
        (c) => ({
            "&": "&amp;",
            "<": "&lt;",
            ">": "&gt;",
            '"': "&quot;",
            "'": "&#039;"
        })[c]
    );
}

function fmtTime(value) {
    if (!value) {
        return "--:--:--";
    }

    try {
        return new Date(value).toLocaleTimeString();
    } catch {
        return String(value);
    }
}

async function getJson(url) {

    const response = await fetch(
        url,
        {
            cache: "no-store"
        }
    );

    if (!response.ok) {
        throw new Error(`HTTP ${response.status}`);
    }

    return response.json();
}
async function loadConfig() {

    const config = await getJson("/api/config");

    const rows = {

        "Kafka": config.kafka?.bootstrap_servers ?? "kafka:9092",

        "Topic entrada":
            config.kafka?.input_topic ?? "tara-events",

        "Topic resultados":
            config.kafka?.output_topic ?? "tara-results",

        "Margen permitido":
            `${config.business?.tolerance_kg ?? 200} kg`,

        "Base de datos":
            "PostgreSQL",

        "Procesamiento":
            "Apache Flink"

    };

    const element = $("config");

    if (!element) {
        return;
    }

    element.innerHTML = Object.entries(rows)
        .map(
            ([key, value]) =>
                `<dt>${esc(key)}</dt><dd>${esc(value)}</dd>`
        )
        .join("");
}

function renderResults(results) {

    const element = $("results");

    if (!element) {
        return;
    }

    if (!results || results.length === 0) {

        element.innerHTML = `
            <tr>
                <td colspan="6">
                    Esperando resultados de pesaje...
                </td>
            </tr>
        `;

        return;
    }

    element.innerHTML = results
        .map((result) => {

            const registered = Number(
                result.tara_registrada_kg ??
                result.registered_tare_kg ??
                0
            );

            const measured = Number(
                result.tara_detectada_kg ??
                result.measured_tare_kg ??
                0
            );

            const difference = Number(
                result.diferencia_kg ??
                result.difference_kg ??
                (measured - registered)
            );

            let alertText = "Sin alerta";
            let alertClass = "result-normal";

            /*
             * REGLA 1:
             * Peso detectado menor que tara registrada.
             * La tolerancia NO aplica en este caso.
             */
            if (measured < registered) {

                alertText = "Tara peso menor";
                alertClass = "result-menor";

            /*
             * REGLA 2:
             * Peso detectado supera la tara registrada
             * en más de 200 kg.
             */
            } else if (measured > registered + 200) {

                alertText = "Tara peso mayor";
                alertClass = "result-mayor";

            /*
             * REGLA 3:
             * Peso igual o superior a la tara registrada,
             * pero dentro de los 200 kg permitidos.
             */
            } else {

                alertText = "Sin alerta";
                alertClass = "result-normal";
            }

            return `
                <tr>

                    <td>
                        ${esc(
                            fmtTime(
                                result.event_time ??
                                result.timestamp
                            )
                        )}
                    </td>

                    <td>
                        ${esc(
                            result.vehiculo ??
                            result.vehicle_id ??
                            result.vehiculo_id ??
                            "—"
                        )}
                    </td>

                    <td>
                        ${registered.toFixed(2)} kg
                    </td>

                    <td>
                        ${measured.toFixed(2)} kg
                    </td>

                    <td>
                        ${difference >= 0 ? "+" : ""}
                        ${difference.toFixed(2)} kg
                    </td>

                    <td class="${alertClass}">
                        ${esc(alertText)}
                    </td>

                </tr>
            `;

        })
        .join("");
}

async function refresh() {

    try {

        const [
            status,
            results
        ] = await Promise.all([
            getJson("/api/status"),
            getJson("/api/results?limit=100")
        ]);

const listaResultados =
    Array.isArray(results?.results)
        ? results.results
        : Array.isArray(results)
            ? results
            : [];

	const totalResultados = listaResultados.length;

	const totalNormales = listaResultados.filter(
   	 (result) =>
        String(result.resultado ?? "").toUpperCase() === "NORMAL"
	).length;

	const totalAlertas = listaResultados.filter(
   	 (result) =>
        String(result.resultado ?? "").toUpperCase() === "ALERTA"
	).length;

	const totalTaraMenor = listaResultados.filter(
    	(result) =>
        String(result.motivo ?? "").toLowerCase() ===
        "tara peso menor"
	).length;

	const totalTaraMayor = listaResultados.filter(
    	(result) =>
        String(result.motivo ?? "").toLowerCase() ===
        "tara peso mayor"
	).length;

        /* Estado general */

        if ($("health")) {

            $("health").textContent =
                status.health
                    ? "STREAMING"
                    : "DEGRADADO";

        }


        /* Pesajes procesados */

        if ($("processed")) {

            $("processed").textContent =
                totalResultados;

        }


        /* Normales */

        if ($("normal")) {

            $("normal").textContent =
                totalNormales;

        }


        /* Alertas */

        if ($("alerts")) {

            $("alerts").textContent =
                totalAlertas;

        }


        /* Tara menor */

        if ($("tara-menor")) {

            $("tara-menor").textContent =
                totalTaraMenor;

        }


        /* Tara mayor */

        if ($("tara-mayor")) {

            $("tara-mayor").textContent =
                totalTaraMayor;

        }


        /* Última actualización */

        if ($("last-update")) {

            $("last-update").textContent =
                new Date().toLocaleTimeString();

        }


        /* Estados */

        if ($("kafka-status")) {

            $("kafka-status").textContent =
                status.kafka
                    ? "CONECTADO"
                    : "DESCONECTADO";

        }

        if ($("flink-status")) {

            $("flink-status").textContent =
                status.flink
                    ? "PROCESANDO"
                    : "DETENIDO";

        }

        if ($("result-status")) {

            $("result-status").textContent =
                results.results?.length
                    ? "RECIBIENDO"
                    : "ESPERANDO";

        }


        /* Tabla */

        renderResults(
            results.results ?? []
        );


    } catch (error) {

        console.error(
            "Error actualizando dashboard:",
            error
        );

        if ($("health")) {

            $("health").textContent =
                "SIN CONEXIÓN";

        }

        if ($("kafka-status")) {

            $("kafka-status").textContent =
                "DESCONECTADO";

        }

        if ($("flink-status")) {

            $("flink-status").textContent =
                "SIN DATOS";

        }

    }
}


/* ========================= */
/* INICIO */
/* ========================= */

async function startDashboard() {

    try {

        await loadConfig();

    } catch (error) {

        console.error(
            "No se pudo cargar la configuración:",
            error
        );

    }

    await refresh();

    setInterval(
        refresh,
        2000
    );
}


startDashboard();
