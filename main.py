import os
import csv
from datetime import date, datetime
from sqlmodel import Field, Session, SQLModel, create_engine, select
from sqlalchemy.exc import OperationalError

# =====================================================================
# BLOQUE 1: Conexión y creación de tablas (Definición del Modelo ED-R)
# =====================================================================

class Productor(SQLModel, table=True):
    id_productor: int = Field(default=None, primary_key=True)
    nombre_completo: str
    comunidad_origen: str
    tipo_certificacion: str

class TabuladorCalidad(SQLModel, table=True):
    id_calidad: int = Field(default=None, primary_key=True)
    grado_calidad: str
    precio_por_kg: float

class LoteEntregado(SQLModel, table=True):
    id_lote: int = Field(default=None, primary_key=True)
    id_productor: int = Field(foreign_key="productor.id_productor")
    id_calidad: int = Field(foreign_key="tabuladorcalidad.id_calidad")
    fecha_recepcion: date
    peso_kg: float

class Pago(SQLModel, table=True):
    id_pago: int = Field(default=None, primary_key=True)
    id_lote: int = Field(foreign_key="loteentregado.id_lote")
    monto_total: float
    estado_pago: str
    fecha_pago: date

sqlite_file_name = "renko_trazabilidad.db"
sqlite_url = f"sqlite:///{sqlite_file_name}"
engine = create_engine(sqlite_url, echo=False)

def inicializar_base_datos():
    """Crea las tablas y verifica el límite de almacenamiento."""
    try:
        SQLModel.metadata.create_all(engine)
        
        # Verificación de seguridad: El archivo no debe exceder 1MB
        if os.path.exists(sqlite_file_name):
            tamano_db = os.path.getsize(sqlite_file_name)
            if tamano_db > 1048576: # 1 MB en bytes
                print("⚠️ ADVERTENCIA: La base de datos ha excedido el límite de 1MB de tamaño.")
    except OperationalError as e:
        print(f"Error operacional: La base de datos está bloqueada o inaccesible. Detalle: {e}")

# =====================================================================
# BLOQUE 2: Pipeline de ingesta (ETL)
# =====================================================================

def extraer_datos_diarios(ruta_csv: str) -> list:
    """Extrae los registros del archivo CSV manual y los limpia usando rutas absolutas."""
    datos_crudos = []
    try:
        # Obtiene la carpeta exacta donde está guardado este archivo main.py
        directorio_actual = os.path.dirname(os.path.abspath(__file__))
        # Une la carpeta con el nombre del archivo para crear la ruta exacta
        ruta_absoluta = os.path.join(directorio_actual, ruta_csv)
        
        with open(ruta_absoluta, mode='r', encoding='utf-8') as archivo:
            lector = csv.DictReader(archivo)
            for fila in lector:
                # Extraemos la fecha como texto primero
                fecha_str = fila["fecha_recepcion"]
                
                # Validamos si tiene formato de barras (DD/MM/AAAA) o guiones (AAAA-MM-DD)
                if "/" in fecha_str:
                    fecha_limpia = datetime.strptime(fecha_str, "%d/%m/%Y").date()
                else:
                    fecha_limpia = date.fromisoformat(fecha_str)

                datos_crudos.append({
                    "id_productor": int(fila["id_productor"]),
                    "id_calidad": int(fila["id_calidad"]),
                    "peso_kg": float(fila["peso_kg"]),
                    "fecha_recepcion": fecha_limpia
                })
        return datos_crudos
    except FileNotFoundError:
        print(f"Error: No se encontró el archivo en la ruta esperada: {ruta_absoluta}")
        return []

# =====================================================================
# BLOQUE 3 y 4: Lógica de cruce de precios, Inserción y Commit
# =====================================================================

def procesar_lotes_y_generar_pagos(datos_extraidos: list):
    """Cruza los datos con el tabulador, inserta el lote y genera el pago."""
    with Session(engine) as session:
        for registro in datos_extraidos:
            # BLOQUE 3: Lógica de cruce de precios
            # Consultamos el precio vigente según la calidad del lote
            statement = select(TabuladorCalidad).where(TabuladorCalidad.id_calidad == registro["id_calidad"])
            calidad_db = session.exec(statement).first()
            
            if not calidad_db:
                print(f"Calidad no encontrada para ID {registro['id_calidad']}. Lote omitido.")
                continue
            
            monto_calculado = registro["peso_kg"] * calidad_db.precio_por_kg
            
            # BLOQUE 4: Inserción de objetos en la BD
            # 4.1 Crear y guardar el lote
            nuevo_lote = LoteEntregado(
                id_productor=registro["id_productor"],
                id_calidad=registro["id_calidad"],
                peso_kg=registro["peso_kg"],
                fecha_recepcion=registro["fecha_recepcion"]
            )
            session.add(nuevo_lote)
            session.commit() # Commit inicial para generar el id_lote
            session.refresh(nuevo_lote) 
            
            # 4.2 Crear y guardar la cuenta por pagar
            nuevo_pago = Pago(
                id_lote=nuevo_lote.id_lote,
                monto_total=monto_calculado,
                estado_pago="Pendiente de Aprobación",
                fecha_pago=date.today()
            )
            session.add(nuevo_pago)
        
        # Commit final para confirmar todos los pagos generados
        session.commit()
        print(f"Se procesaron con éxito {len(datos_extraidos)} lotes y se generaron sus pagos correspondientes.")

# =====================================================================
# SCRIPT DE EJECUCIÓN (Para tu Demo)
# =====================================================================

def cargar_catalogos_iniciales():
    """Función auxiliar para llenar los datos maestros (solo la primera vez)."""
    with Session(engine) as session:
        if not session.exec(select(TabuladorCalidad)).first():
            session.add(TabuladorCalidad(id_calidad=1, grado_calidad="Especialidad 85+", precio_por_kg=120.50))
            session.add(TabuladorCalidad(id_calidad=2, grado_calidad="Comercial Alta", precio_por_kg=85.00))
            session.add(Productor(id_productor=101, nombre_completo="Juan Pérez", comunidad_origen="Finca El Paraíso", tipo_certificacion="Orgánico"))
            session.commit()

if __name__ == "__main__":
    print("Iniciando sistema...")
    inicializar_base_datos()
    cargar_catalogos_iniciales()
    
    # Simulación de la ejecución diaria
    archivo_csv = "entregas_diarias.csv"
    datos_nuevos = extraer_datos_diarios(archivo_csv)
    
    if datos_nuevos:
        procesar_lotes_y_generar_pagos(datos_nuevos)