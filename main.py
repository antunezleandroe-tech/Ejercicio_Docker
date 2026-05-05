import asyncio
import logging
import os
import ssl
import signal
import aiomqtt

# Corrutina: incrementa el contador cada 3 segundos.
async def incrementar_contador(estado):
    """
    Esta tarea se encarga de la lógica de negocio interna. 
    Se utiliza un bucle infinito con sleep no bloqueante para mantener el contador activo sin detener el resto del programa.
    """
    while True:
        await asyncio.sleep(3)
        # Se modifica el valor dentro del diccionario compartido para evitar el uso de variables globales.
        estado["contador"] += 1
        logging.info(f"Valor actualizado a: {estado['contador']}")

# Corrutina: Publica el estado cada 5 segundos.
async def publicar_estado(client, estado, topic_pub):
    """
    Representa la salida de datos hacia el broker. 
    Recibe el cliente único para realizar la publicación del valor actual del contador de forma periódica.
    """
    while True:
        await asyncio.sleep(5)
        # Se convierte el contador a string ya que el payload de MQTT suele esperar tipos bytes o string.
        await client.publish(topic_pub, payload=str(estado["contador"]))
        logging.info(f"Contador publicado: {estado['contador']} -> {topic_pub}")

#Corrutinas: Atienden cada tópico de forma independiente.
async def atender_topico_1(mensaje):
    """
    Procesador específico para el primer tópico. 
    Permite separar la lógica de procesamiento según la procedencia del mensaje.
    """
    logging.info(f"Recibido en Tópico 1: {mensaje.payload.decode()}")

async def atender_topico_2(mensaje):
    """
    Procesador específico para el segundo tópico. 
    Mantiene el código modular y fácil de escalar si se añaden más suscripciones.
    """
    logging.info(f"Recibido en Tópico 2: {mensaje.payload.decode()}")

# Corrutina: Enruta los mensajes entrantes a sus tareas correspondientes.
async def escuchar_mensajes(client, topic_sub_1, topic_sub_2):
    """
    Gestiona la entrada de datos. 
    Se utiliza un iterador asíncrono sobre 'client.messages' para recibir notificaciones del broker en tiempo real.
    """
    await client.subscribe([(topic_sub_1, 1), (topic_sub_2, 1)])
    async for mensaje in client.messages:
        topic_recibido = str(mensaje.topic)
        # Se utiliza create_task para que el procesamiento del mensaje no bloquee la recepción de nuevos mensajes.
        if topic_recibido == topic_sub_1:
            asyncio.create_task(atender_topico_1(mensaje), name="Task-Topic1")
        elif topic_recibido == topic_sub_2:
            asyncio.create_task(atender_topico_2(mensaje), name="Task-Topic2")

async def main():
    # Configuración del log para cumplir con el requisito de visibilidad de las tareas.
    # El atributo '%(taskName)s' requiere que las tareas se creen con un nombre explícito.
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s - [%(taskName)s] - %(levelname)s: %(message)s"
    )

    # Configuración dinámica mediante variables de entorno, ideal para despliegues en contenedores.
    broker_url = os.environ.get("BROKER")
    topic_sub_1 = os.environ.get("TOPICO_SUS1")
    topic_sub_2 = os.environ.get("TOPICO_SUS2")
    topic_pub = os.environ.get("TOPICO_PUB")

    # Objeto mutable para compartir información entre corrutinas sin recurrir a 'global'.
    estado = {"contador": 0}

    # Creación del contexto SSL para habilitar la comunicación cifrada MQTTS sobre el puerto 8883.
    tls_context = ssl.create_default_context()

    # Uso de 'async with' para garantizar que el cliente MQTT se cierre correctamente al finalizar o fallar.
    async with aiomqtt.Client(hostname=broker_url, port=8883, tls_context=tls_context) as client:
        # TaskGroup asegura que si una tarea falla, todas las demás se cancelen de forma controlada.
        async with asyncio.TaskGroup() as tg:
            tg.create_task(incrementar_contador(estado), name="Task-Incrementador")
            tg.create_task(publicar_estado(client, estado, topic_pub), name="Task-Publicador")
            tg.create_task(escuchar_mensajes(client, topic_sub_1, topic_sub_2), name="Task-Escuchador")

if __name__ == "__main__":
    # Gestión de señales del sistema para entornos Docker. 
    # SIGTERM es la señal que envía Docker Stop para solicitar un apagado ordenado.
    def atrapar_sigterm(signum, frame):
        raise SystemExit() # Convierte la señal en una excepción que Python puede capturar.

    # Registro del manejador de señales.
    signal.signal(signal.SIGTERM, atrapar_sigterm)

    # Bloque de captura final para manejar interrupciones de teclado (Ctrl+C) o señales de Docker.
    try:
        asyncio.run(main())
    except (KeyboardInterrupt, SystemExit):
        # El uso de flush=True asegura que el mensaje se escriba en los logs de Docker antes de que el proceso termine.
        print("Interrupción interceptada: Cerrando conexión con el broker", flush=True)