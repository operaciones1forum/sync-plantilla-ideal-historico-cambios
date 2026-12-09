"""Combina plantilla ideal y ocupación Oracle en una instantánea PostgreSQL.

Dependencias:
    pip install oracledb pandas python-dotenv "psycopg[binary]"

Uso:
    .venv\\Scripts\\python.exe generar_plantilla_ocupada.py --env-file "C:\\ruta\\al\\.env"

Si no se indica --env-file, se busca un archivo .env junto a este script.
También se pueden definir las variables SPI_* directamente en el entorno.
La conexión usa el modo Thin por defecto. Para usar el modo Thick, define
ORACLE_CLIENT_LIB_DIR con la ruta de Oracle Instant Client.
PostgreSQL es el destino de los datos. POSTGRES_TABLE debe indicar una tabla
existente, opcionalmente precedida por su esquema. Las filas base salen de la
última plantilla de formularios_plantillaidealv2 por cargo y sucursal; la
ocupación de Oracle se incorpora cuando existe. Solo agrega instantáneas nuevas
cuando los datos cambian; nunca actualiza ni elimina filas existentes.
"""

from __future__ import annotations

import argparse
import os
from collections import Counter
from datetime import datetime
from pathlib import Path

import oracledb
import pandas as pd
import psycopg
from dotenv import load_dotenv
from psycopg import sql


POSTGRES_IDENTITY_COLUMN = "id"
POSTGRES_TARGET_TABLE = "public.formularios_plantillaidealhistorico"
POSTGRES_COLUMN_MAPPING = {
    "date_register": "fecha",
    "id_compania": "cia_codcia",
    "id_departamento": "id_departamento",
    "id_sucursal": "id_sucursal",
    "codsuc": "dis_nomina",
    "id_cargo_id": "id_cargo_id",
    "activo": "activo",
    "plantilla_ideal": "plantilla_ideal",
    "plantilla_ocupado": "cant_ocu",
    "cant_sit": "cant_sit",
    "cant_vac": "cant_vac",
}
POSTGRES_CARGO_TABLE = "public.formularios_cargosplantillaideal"
POSTGRES_IDEAL_TABLE = "public.formularios_plantillaidealv2"


SQL_QUERY = """
SELECT
    TIENDA.CIA_CODCIA,
    TIENDA.DIS_NOMINA,
    TIENDA.CODCTB AS ID_SUCURSAL,
    TIENDA.DESSUC AS NOMBRE_SUCURSAL,
    CARGO.ID_CARGO,
    EO_CARGO.NOMBRE AS NOMBRE_CARGO,
    MAX(CASE
        WHEN CARGO.ID_CARGO = 'AO41' THEN 'CONSULTORIA JURIDICA'
        WHEN CARGO.ID_CARGO IN (
            'A107', 'C014', 'CO47', 'R005', 'S034', 'T016'
        ) THEN 'ADMINISTRATIVO'
        WHEN CARGO.ID_CARGO = 'G006' THEN 'SUPERVISORIOS'
        WHEN EO_CARGO.NOMBRE_NORMALIZADO IN (
            'ANALISTA DE CUENTAS POR PAGAR',
            'ANALISTA DE IT',
            'ANALISTA DE PMC',
            'ANALISTA INTEGRAL DE ATENCION AL PERSONAL',
            'ANALISTA IT',
            'ESPECIALISTA DE SALUD Y SEGURIDAD LABORAL',
            'SUPERVISOR DE SERVICIOS GENERALES',
            'TECNICO DE SERVICIOS GENERALES'
        ) THEN 'ADMINISTRATIVO'
        WHEN EO_CARGO.NOMBRE_NORMALIZADO IN (
            'ANALISTA DE ATENCION AL CLIENTE E INCIDENCIAS',
            'ANALISTA DE RECAUDACION',
            'COORDINADOR ATENCION AL CLIENTE',
            'COORDINADOR DE ATENCION AL CLIENTE',
            'OPERADOR DE ATENCION AL CLIENTE',
            'OPERADOR DE CONTROL DE PRECIOS'
        ) THEN 'ATENCION AL CLIENTE'
        WHEN EO_CARGO.NOMBRE_NORMALIZADO IN (
            'COORDINADOR DE HIGIENE Y MANTENIMIENTO',
            'OPERADOR DE HIGIENE Y MANTENIMIENTO'
        ) THEN 'ATENCION AL CLIENTE'
        WHEN EO_CARGO.NOMBRE_NORMALIZADO IN (
            'COORDINADOR DE CARNICERIA',
            'COORDINADOR DE CHARCUTERIA Y CONGELADOS',
            'COORDINADOR DE FRUVER',
            'OPERADOR DE CARNICERIA',
            'OPERADOR DE CHARCUTERIA Y CONGELADOS',
            'OPERADOR DE FRUVER'
        ) THEN 'CARNICERIA, REFRIGERADOS Y FRUVER'
        WHEN EO_CARGO.NOMBRE_NORMALIZADO IN (
            'COORDINADOR DE CONTROL INTERNO',
            'COORDINADOR REGIONAL DE CONTROL INTERNO',
            'OPERADOR DE CECOM',
            'OPERADOR DE CONTROL INTERNO',
            'PARKING',
            'PROTOCOLO'
        ) THEN 'CONTROL INTERNO'
        WHEN EO_CARGO.NOMBRE_NORMALIZADO IN (
            'ANALISTA DE INVENTARIO',
            'ANALISTA DE RECEPCION',
            'AUDITOR DE CARGA',
            'AUDITOR DE INVENTARIO Y LOGISTICA',
            'COORDINADOR DE ALMACEN',
            'COORDINADOR DE INVENTARIO',
            'COORDINADOR DE PISO DE VENTA',
            'COORDINADOR DE RECEPCION',
            'OPERADOR DE ALMACEN',
            'OPERADOR DE AVERIAS',
            'OPERADOR DE MONTACARGAS',
            'OPERADOR DE PISO DE VENTA',
            'OPERADOR DE TRANSPORTE',
            'RECEPTOR'
        ) THEN 'PISO DE VENTA Y ALMACEN'
        WHEN EO_CARGO.NOMBRE_NORMALIZADO IN (
            'JEFE DE LOGISTICA',
            'SUBGERENTE ADMINISTRATIVO Y ATC',
            'SUBGERENTE DE LOGISTICA',
            'SUBGERENTE DE PERECEDEROS',
            'SUBGERENTE DE PISO DE VENTA'
        ) THEN 'SUPERVISORIOS'
        ELSE 'OTROS / SIN CLASIFICAR'
    END) AS CATEGORIA_CARGO,
    COUNT(TIENDA.CEDULA)
        - COUNT(CASE WHEN SITU.STAT_CODSTA = 'VAC'
                     THEN NULL ELSE SITU.TRAB_FICTRA END) AS CANT_OCU,
    COUNT(CASE WHEN SITU.STAT_CODSTA = 'VAC'
               THEN NULL ELSE SITU.TRAB_FICTRA END) AS CANT_SIT,
    COUNT(CASE WHEN SITU.STAT_CODSTA <> 'VAC'
               THEN NULL ELSE SITU.TRAB_FICTRA END) AS CANT_VAC
FROM (
    SELECT
        NM_EM.CIA_CODCIA,
        NM_EM.TNOM_TIPNOM AS DIS_NOMINA,
        NM_EM.FICHA,
        NM_EM.CEDULA,
        SUC.CODCTB,
        CASE WHEN SUC.DESSUC IS NULL
             THEN 'CONFIDENCIAL' ELSE SUC.DESSUC END AS DESSUC
    FROM (
        SELECT PERSONAL_INT.*, EOPER.E_MAIL1, EOPER.CELULAR
        FROM (
            SELECT NM.*,
                   RANK() OVER (
                       PARTITION BY NM.CEDULA ORDER BY NM.FECING DESC
                   ) AS RANK_INGRESO
            FROM NM_EMPLEADO NM
            WHERE NM.CIA_CODCIA = '01'
        ) PERSONAL_INT
        INNER JOIN EO_PERSONA EOPER
            ON PERSONAL_INT.ID_PERSONA = EOPER.ID
        WHERE PERSONAL_INT.RANK_INGRESO = '1'
          AND PERSONAL_INT.FECRET IS NULL
    ) NM_EM
    LEFT JOIN (
        SELECT CODSUC, DESSUC, CODCTB
        FROM INFOCENT.NMT038
        WHERE CODCTB IS NOT NULL
        GROUP BY CODSUC, DESSUC, CODCTB
    ) SUC ON SUC.CODSUC = NM_EM.TNOM_TIPNOM
    LEFT JOIN (
        SELECT ID_EMPRESA, FICHA, ID_NOMINA
        FROM NM_RELACION_PAGO
    ) RELACION_PAGO
        ON NM_EM.FICHA = RELACION_PAGO.FICHA
       AND NM_EM.CIA_CODCIA = RELACION_PAGO.ID_EMPRESA
       AND NM_EM.TNOM_TIPNOM = RELACION_PAGO.ID_NOMINA
    WHERE NM_EM.CIA_CODCIA = '01'
) TIENDA
LEFT JOIN (
    SELECT ULT_CARGO.*
    FROM (
        SELECT
            ID_EMPRESA,
            FICHA,
            CASE
                WHEN ID_CARGO IN ('A016', 'A017', 'CO86', 'A057')
                    THEN 'A107'
                WHEN ID_CARGO = 'O021' AND FICHA = 'CA0954'
                    THEN 'O020'
                WHEN ID_CARGO = 'C040' THEN 'C003'
                ELSE ID_CARGO
            END AS ID_CARGO,
            FECHA_INI,
            ID_CAMBIO,
            OBSERVA,
            RANK() OVER (
                PARTITION BY FICHA ORDER BY FECHA_INI DESC
            ) AS RANK_CARGO
        FROM NM_HIST_CARGO
        WHERE ID_EMPRESA = '01'
    ) ULT_CARGO
    WHERE ULT_CARGO.RANK_CARGO = '1'
) CARGO
    ON TIENDA.FICHA = CARGO.FICHA
   AND TIENDA.CIA_CODCIA = CARGO.ID_EMPRESA
LEFT JOIN (
    SELECT CIA_CODCIA, TRAB_FICTRA, STAT_CODSTA, FECINI, FECFIN, OBSSTA
    FROM NMM007
    WHERE (SELECT TRUNC(SYSDATE) FROM DUAL) BETWEEN FECINI AND FECFIN
      AND STAT_CODSTA IN ('SUAB', 'SUSP', 'SUTL', 'VAC')
) SITU
    ON SITU.CIA_CODCIA = TIENDA.CIA_CODCIA
   AND SITU.TRAB_FICTRA = TIENDA.FICHA
LEFT JOIN (
    SELECT
        ID_EMPRESA,
        ID,
        NOMBRE,
        REPLACE(
            TRANSLATE(
                REGEXP_REPLACE(
                    TRIM(UPPER(NOMBRE)),
                    ' [(](DIURNO|NOCTURNO)[)]$',
                    ''
                ),
                'ÁÉÍÓÚÜÑ',
                'AEIOUUN'
            ),
            'MANTEMINIENTO',
            'MANTENIMIENTO'
        ) AS NOMBRE_NORMALIZADO
    FROM EO_CARGO
) EO_CARGO
    ON EO_CARGO.ID_EMPRESA = TIENDA.CIA_CODCIA
   AND EO_CARGO.ID = CARGO.ID_CARGO
GROUP BY
    TIENDA.CIA_CODCIA,
    TIENDA.DIS_NOMINA,
    TIENDA.CODCTB,
    TIENDA.DESSUC,
    CARGO.ID_CARGO,
    EO_CARGO.NOMBRE
ORDER BY
    TIENDA.CIA_CODCIA,
    TIENDA.DIS_NOMINA,
    CARGO.ID_CARGO
"""


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Sincroniza la plantilla ocupada diaria con PostgreSQL."
    )
    parser.add_argument(
        "--env-file",
        type=Path,
        default=Path(__file__).resolve().with_name(".env"),
        help="Ruta al .env con las credenciales SPI (por defecto, junto al script).",
    )
    return parser.parse_args()


def get_connection_parameters() -> tuple[str, str, str]:
    required = (
        "SPI_USER",
        "SPI_PASSWORD",
        "SPI_HOST",
        "SPI_PORT",
        "SPI_SERVICE_NAME",
    )
    missing = [name for name in required if not os.getenv(name)]
    if missing:
        raise RuntimeError(
            "Faltan variables de entorno requeridas: " + ", ".join(missing)
        )

    try:
        port = int(os.environ["SPI_PORT"])
    except ValueError as error:
        raise RuntimeError("SPI_PORT debe ser un número entero.") from error

    dsn = (
        f"{os.environ['SPI_HOST']}:{port}/"
        f"{os.environ['SPI_SERVICE_NAME']}"
    )
    return os.environ["SPI_USER"], os.environ["SPI_PASSWORD"], dsn


def initialize_oracle_client(client_dir: str | None) -> None:
    if not client_dir:
        return

    client_path = Path(client_dir).expanduser()
    if not client_path.is_dir():
        raise FileNotFoundError(
            f"ORACLE_CLIENT_LIB_DIR no existe o no es una carpeta: "
            f"{client_path.resolve()}. Configúralo con la ruta de la carpeta "
            "de Oracle Instant Client que contiene oci.dll."
        )
    if not (client_path / "oci.dll").is_file():
        raise FileNotFoundError(
            f"No se encontró oci.dll en ORACLE_CLIENT_LIB_DIR: "
            f"{client_path.resolve()}. Usa la carpeta exacta donde está "
            "Oracle Instant Client."
        )

    oracledb.init_oracle_client(lib_dir=str(client_path.resolve()))


def get_postgres_configuration() -> tuple[str, int, str, str, str, str]:
    required = (
        "POSTGRES_HOST",
        "POSTGRES_PORT",
        "POSTGRES_DB",
        "POSTGRES_USER",
        "POSTGRES_PASSWORD",
    )
    missing = [name for name in required if not os.getenv(name)]
    if missing:
        raise RuntimeError(
            "Faltan variables PostgreSQL requeridas: " + ", ".join(missing)
        )

    try:
        port = int(os.environ["POSTGRES_PORT"])
    except ValueError as error:
        raise RuntimeError("POSTGRES_PORT debe ser un número entero.") from error

    return (
        os.environ["POSTGRES_HOST"],
        port,
        os.environ["POSTGRES_DB"],
        os.environ["POSTGRES_USER"],
        os.environ["POSTGRES_PASSWORD"],
        POSTGRES_TARGET_TABLE,
    )


def postgres_table_identifier(table_name: str) -> sql.Identifier:
    parts = table_name.split(".")
    if len(parts) not in (1, 2) or any(not part for part in parts):
        raise ValueError(
            "POSTGRES_TABLE debe tener el formato tabla o esquema.tabla."
        )
    return sql.Identifier(*parts)


def postgres_rows(result: pd.DataFrame) -> list[tuple[object, ...]]:
    rows: list[tuple[object, ...]] = []
    for row in result.itertuples(index=False, name=None):
        values = []
        for value in row:
            if pd.isna(value):
                values.append(None)
            elif hasattr(value, "item"):
                values.append(value.item())
            else:
                values.append(value)
        rows.append(tuple(values))
    return rows


def read_cargo_reference(
    postgres_config: tuple[str, int, str, str, str, str],
) -> pd.DataFrame:
    host, port, database, user, password, _ = postgres_config
    cargo_table = postgres_table_identifier(POSTGRES_CARGO_TABLE)
    query = sql.SQL(
        "SELECT cargo.id_cargo, "
        "cargo.departamento_id AS id_departamento, "
        "cargo.id AS id_cargo_id, cargo.activo "
        "FROM {} AS cargo "
        "WHERE cargo.id_cargo IS NOT NULL "
        "ORDER BY cargo.id_cargo, cargo.activo DESC, cargo.id DESC"
    ).format(cargo_table)

    with psycopg.connect(
        host=host,
        port=port,
        dbname=database,
        user=user,
        password=password,
        connect_timeout=10,
    ) as connection:
        connection.execute("SET TRANSACTION READ ONLY")
        with connection.cursor() as cursor:
            cursor.execute(query)
            columns = [column.name.lower() for column in cursor.description]
            rows = cursor.fetchall()

    return pd.DataFrame.from_records(rows, columns=columns)


def read_ideal_reference(
    postgres_config: tuple[str, int, str, str, str, str],
) -> pd.DataFrame:
    host, port, database, user, password, _ = postgres_config
    ideal_table = postgres_table_identifier(POSTGRES_IDEAL_TABLE)
    query = sql.SQL(
        "SELECT DISTINCT ON (id_cargo_id, id_sucursal) "
        "id_cargo_id, id_sucursal, id_sucursal_spi, plantilla_ideal "
        "FROM {} "
        "ORDER BY id_cargo_id, id_sucursal, "
        "date_register DESC NULLS LAST, id DESC"
    ).format(ideal_table)

    with psycopg.connect(
        host=host,
        port=port,
        dbname=database,
        user=user,
        password=password,
        connect_timeout=10,
    ) as connection:
        connection.execute("SET TRANSACTION READ ONLY")
        with connection.cursor() as cursor:
            cursor.execute(query)
            columns = [column.name.lower() for column in cursor.description]
            rows = cursor.fetchall()

    return pd.DataFrame.from_records(rows, columns=columns)


def build_snapshot_from_references(
    result: pd.DataFrame,
    cargo_reference: pd.DataFrame,
    ideal_reference: pd.DataFrame,
) -> pd.DataFrame:
    required_result = {
        "id_cargo",
        "id_sucursal",
        "nombre_cargo",
        "cant_ocu",
        "cant_sit",
        "cant_vac",
    }
    required_reference = {"id_cargo", "id_departamento", "id_cargo_id", "activo"}
    required_ideal_reference = {
        "id_cargo_id",
        "id_sucursal",
        "id_sucursal_spi",
        "plantilla_ideal",
    }
    missing_result = required_result.difference(result.columns)
    if missing_result:
        raise ValueError(
            "La consulta de Oracle no devolvió estas columnas: "
            + ", ".join(sorted(missing_result))
        )
    missing_reference = required_reference.difference(cargo_reference.columns)
    if missing_reference:
        raise ValueError(
            "La consulta de cargos no devolvió estas columnas: "
            + ", ".join(sorted(missing_reference))
        )
    missing_ideal_reference = required_ideal_reference.difference(
        ideal_reference.columns
    )
    if missing_ideal_reference:
        raise ValueError(
            "La consulta de plantillas no devolvió estas columnas: "
            + ", ".join(sorted(missing_ideal_reference))
        )

    snapshot = ideal_reference.merge(
        cargo_reference,
        on="id_cargo_id",
        how="left",
        validate="many_to_one",
        indicator=True,
    )
    missing_cargos = snapshot["_merge"] != "both"
    if missing_cargos.any():
        missing_ids = (
            snapshot.loc[missing_cargos, "id_cargo_id"]
            .dropna()
            .astype(str)
            .unique()
            .tolist()
        )
        examples = ", ".join(missing_ids[:10]) or "(id_cargo_id vacío)"
        raise ValueError(
            f"{int(missing_cargos.sum())} filas de plantilla ideal no tienen "
            f"cargo relacionado en {POSTGRES_CARGO_TABLE}. IDs: {examples}"
        )

    snapshot = snapshot.drop(columns="_merge")
    snapshot["_cargo_join_key"] = (
        snapshot["id_cargo"].astype("string").str.strip().str.upper()
    )
    snapshot["_sucursal_join_key"] = (
        snapshot["id_sucursal"].astype("string").str.strip()
    )

    occupancy = result.copy()
    occupancy["_cargo_join_key"] = (
        occupancy["id_cargo"].astype("string").str.strip().str.upper()
    )
    occupancy["_sucursal_join_key"] = (
        occupancy["id_sucursal"].astype("string").str.strip()
    )
    occupancy = (
        occupancy.groupby(
            ["_cargo_join_key", "_sucursal_join_key"],
            as_index=False,
            dropna=False,
        )
        .agg(
            nombre_cargo=("nombre_cargo", "first"),
            cant_ocu=("cant_ocu", "sum"),
            cant_sit=("cant_sit", "sum"),
            cant_vac=("cant_vac", "sum"),
        )
    )
    snapshot = snapshot.merge(
        occupancy,
        on=["_cargo_join_key", "_sucursal_join_key"],
        how="left",
        validate="many_to_one",
    )
    missing_occupancy = snapshot["cant_ocu"].isna()
    if missing_occupancy.any():
        print(
            f"{int(missing_occupancy.sum())} filas de plantilla ideal no "
            "tienen ocupación en Oracle para esa sucursal; se asignan "
            "ocupación, situación y vacantes en 0."
        )
    for column in ("cant_ocu", "cant_sit", "cant_vac"):
        snapshot[column] = snapshot[column].fillna(0).astype("int64")

    snapshot["cia_codcia"] = "01"
    snapshot["dis_nomina"] = snapshot["id_sucursal_spi"]
    return snapshot.rename(columns={"id_cargo": "id_cargo_spi"})


def map_result_to_postgres(
    result: pd.DataFrame,
    run_date: datetime,
) -> pd.DataFrame:
    missing_source_columns = [
        source_column
        for source_column in POSTGRES_COLUMN_MAPPING.values()
        if source_column not in result.columns
    ]
    if missing_source_columns:
        raise ValueError(
            "Faltan columnas del resultado necesarias para PostgreSQL: "
            + ", ".join(missing_source_columns)
        )

    mapped = result[list(POSTGRES_COLUMN_MAPPING.values())].copy()
    mapped = mapped.rename(
        columns={
            source_column: target_column
            for target_column, source_column in POSTGRES_COLUMN_MAPPING.items()
        }
    )
    mapped["id_departamento"] = mapped["id_departamento"].astype("string")
    mapped["personal_entrenamiento"] = 0
    mapped["personal_promocion"] = 0
    mapped["vacante_turno_1"] = 0
    mapped["vacante_turno_2"] = 0
    mapped["vacante_turno_3"] = 0
    missing_ideals = mapped["plantilla_ideal"].isna()
    if missing_ideals.any():
        print(
            f"{int(missing_ideals.sum())} filas no tienen plantilla ideal "
            "registrada para su sucursal; se asigna valor 0."
        )
    mapped["plantilla_ideal"] = mapped["plantilla_ideal"].fillna(0)
    mapped["date_register"] = run_date
    return mapped


def append_snapshot_if_changed(
    result: pd.DataFrame,
    run_date: datetime,
    postgres_config: tuple[str, int, str, str, str, str],
) -> tuple[str, int]:
    host, port, database, user, password, table_name = postgres_config
    table = postgres_table_identifier(table_name)
    postgres_result = map_result_to_postgres(result, run_date)
    columns = list(postgres_result.columns)
    identifiers = [sql.Identifier(column) for column in columns]
    new_rows = postgres_rows(postgres_result)
    date_register_index = columns.index("date_register")
    payload_columns = [
        column for column in columns if column != "date_register"
    ]
    payload_identifiers = [
        sql.Identifier(column) for column in payload_columns
    ]
    new_payload_rows = [
        row[:date_register_index] + row[date_register_index + 1 :]
        for row in new_rows
    ]
    insert_query = sql.SQL("INSERT INTO {} ({}) VALUES ({})").format(
        table,
        sql.SQL(", ").join(identifiers),
        sql.SQL(", ").join(sql.Placeholder() for _ in columns),
    )
    latest_snapshot_query = sql.SQL("SELECT MAX({}) FROM {}").format(
        sql.Identifier("date_register"),
        table,
    )
    snapshot_rows_query = sql.SQL(
        "SELECT {} FROM {} WHERE {} = %s"
    ).format(
        sql.SQL(", ").join(payload_identifiers),
        table,
        sql.Identifier("date_register"),
    )

    with psycopg.connect(
        host=host,
        port=port,
        dbname=database,
        user=user,
        password=password,
        connect_timeout=10,
    ) as connection:
        with connection.cursor() as cursor:
            if "." in table_name:
                schema_name, relation_name = table_name.split(".")
                cursor.execute(
                    """
                    SELECT column_name, is_nullable, column_default,
                           is_identity, is_generated
                    FROM information_schema.columns
                    WHERE table_schema = %s AND table_name = %s
                    """,
                    (schema_name, relation_name),
                )
            else:
                cursor.execute(
                    """
                    SELECT column_name, is_nullable, column_default,
                           is_identity, is_generated
                    FROM information_schema.columns
                    WHERE table_name = %s
                      AND table_schema = ANY(current_schemas(false))
                    """,
                    (table_name,),
                )
            table_columns = {
                name: {
                    "nullable": nullable == "YES",
                    "has_default": default is not None,
                    "is_identity": identity == "YES",
                    "is_generated": generated != "NEVER",
                }
                for name, nullable, default, identity, generated in cursor.fetchall()
            }
            if not table_columns:
                raise RuntimeError(
                    f"No se encontró la tabla PostgreSQL configurada: {table_name}"
                )

            missing_target_columns = [
                column for column in columns if column not in table_columns
            ]
            if missing_target_columns:
                raise RuntimeError(
                    "La tabla PostgreSQL no contiene las columnas mapeadas: "
                    + ", ".join(missing_target_columns)
                )

            missing_required_columns = [
                column
                for column, properties in table_columns.items()
                if column not in columns
                and column != POSTGRES_IDENTITY_COLUMN
                and not properties["nullable"]
                and not properties["has_default"]
                and not properties["is_identity"]
                and not properties["is_generated"]
            ]
            if missing_required_columns:
                raise RuntimeError(
                    "Se cancela la sincronización sin modificar la tabla. "
                    "Faltan asociaciones para columnas obligatorias: "
                    + ", ".join(missing_required_columns)
                )

            cursor.execute(latest_snapshot_query)
            latest_snapshot = cursor.fetchone()[0]
            if latest_snapshot is None:
                if not new_rows:
                    return "Sin filas de origen; tabla sin cambios", 0
                cursor.executemany(insert_query, new_rows)
                return "Primera instantánea insertada", len(new_rows)

            cursor.execute(snapshot_rows_query, (latest_snapshot,))
            latest_rows = cursor.fetchall()
            if Counter(latest_rows) == Counter(new_payload_rows):
                return "Sin cambios; instantánea existente conservada", 0

            if not new_rows:
                return "Resultado vacío; tabla sin cambios", 0
            cursor.executemany(insert_query, new_rows)
            return "Nueva instantánea insertada por cambios", len(new_rows)


def main() -> None:
    args = parse_args()
    load_dotenv(dotenv_path=args.env_file, override=False)
    postgres_config = get_postgres_configuration()
    user, password, dsn = get_connection_parameters()

    initialize_oracle_client(os.getenv("ORACLE_CLIENT_LIB_DIR"))

    run_date = datetime.now().astimezone()

    connection = oracledb.connect(user=user, password=password, dsn=dsn)
    try:
        with connection.cursor() as cursor:
            cursor.arraysize = 1000
            cursor.execute(SQL_QUERY)
            columns = [column[0].lower() for column in cursor.description]
            rows = cursor.fetchall()
    finally:
        connection.close()

    result = pd.DataFrame.from_records(rows, columns=columns)
    result.columns = [column.lower() for column in result.columns]
    cargo_reference = read_cargo_reference(postgres_config)
    ideal_reference = read_ideal_reference(postgres_config)
    result = build_snapshot_from_references(
        result,
        cargo_reference,
        ideal_reference,
    )
    result.insert(0, "fecha", run_date.date())
    column_order = [
        "fecha",
        "cia_codcia",
        "id_sucursal",
        "dis_nomina",
        "id_cargo_spi",
        "nombre_cargo",
        "id_departamento",
        "id_cargo_id",
        "activo",
        "plantilla_ideal",
        "cant_ocu",
        "cant_sit",
        "cant_vac",
    ]
    result = result[column_order]
    message, stored_rows = append_snapshot_if_changed(
        result,
        run_date,
        postgres_config,
    )
    print(f"{message} en PostgreSQL ({postgres_config[-1]}).")
    print(f"Filas: {len(result):,}")
    print(f"Columnas: {len(result.columns)}")
    print(f"Filas almacenadas: {stored_rows:,}")


if __name__ == "__main__":
    main()
