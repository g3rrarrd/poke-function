import io
import os
import azure.functions as func
import json
import logging
import requests
import pandas as pd
from dotenv import load_dotenv
from azure.storage.blob import BlobServiceClient
import random

load_dotenv()

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Variables de entorno
DOMAIN = os.getenv("DOMAIN")
AZURE_STORAGE_CONNECTION_STRING = os.getenv("AZURE_STORAGE_CONNECTION_STRING")
BLOB_CONTAINER_NAME = os.getenv("BLOB_CONTAINER_NAME")
STORAGE_ACCOUNT_NAME = os.getenv("STORAGE_ACCOUNT_NAME")


# -----------------------------
# Clase para manejar el reporte Pokémon
# -----------------------------
class PokemonReportGenerator:
    def __init__(self, pokemon_type: str):
        self.pokemon_type = pokemon_type
        self.base_url = "https://pokeapi.co/api/v2/type"

    def fetch_pokemons(self) -> list:
        url = f"{self.base_url}/{self.pokemon_type}"
        logger.info(f"Fetching pokemons of type: {self.pokemon_type}")

        try:
            response = requests.get(url, timeout=30)
            response.raise_for_status()
            data = response.json()
            return [p["pokemon"] for p in data.get("pokemon", [])]
        except requests.RequestException as e:
            logger.error(f"Error fetching pokemons: {e}")
            return []

    def fetch_pokemon_details(self, pokemon_url: str) -> dict:
        try:
            response = requests.get(pokemon_url, timeout=30)
            response.raise_for_status()
            detail_data = response.json()

            stats = {stat["stat"]["name"]: stat["base_stat"] for stat in detail_data.get("stats", [])}

            abilities = [a["ability"]["name"] for a in detail_data.get("abilities", [])]
            abilities_str = ", ".join(abilities)

            return {
                "HP": stats.get("hp"),
                "Attack": stats.get("attack"),
                "Defense": stats.get("defense"),
                "Special Attack": stats.get("special-attack"),
                "Special Defense": stats.get("special-defense"),
                "Speed": stats.get("speed"),
                "Abilities": abilities_str
            }

        except requests.RequestException as e:
            logger.warning(f"Error fetching details for pokemon at {pokemon_url}: {e}")
            return {
                "HP": None, "Attack": None, "Defense": None,
                "Special Attack": None, "Special Defense": None,
                "Speed": None, "Abilities": ""
            }

    def build_enriched_list(self) -> list:
        pokemons = self.fetch_pokemons()
        enriched_list = []

        for p in pokemons:
            name = p["name"]
            url = p["url"]

            details = self.fetch_pokemon_details(url)

            enriched_list.append({
                "name": name,
                "url": url,
                **details
            })

        return enriched_list

    def generate_csv_bytes(self, enriched_list: list) -> bytes:
        if not enriched_list:
            logger.warning("No pokemons found to generate CSV")
            return b""

        df = pd.DataFrame(enriched_list)
        output = io.StringIO()
        df.to_csv(output, index=False, encoding="utf-8")
        csv_bytes = output.getvalue().encode("utf-8")
        output.close()

        return csv_bytes


# -----------------------------
# Clase para manejar Azure Blob Storage
# -----------------------------
class AzureBlobUploader:
    def __init__(self):
        self.blob_service_client = BlobServiceClient.from_connection_string(AZURE_STORAGE_CONNECTION_STRING)
        self.container_client = self.blob_service_client.get_container_client(BLOB_CONTAINER_NAME)

    def upload_blob(self, blob_name: str, data: bytes):
        blob_client = self.container_client.get_blob_client(blob_name)
        blob_client.upload_blob(data, overwrite=True)
        logger.info(f"Blob {blob_name} uploaded successfully.")

    def build_blob_url(self, blob_name: str) -> str:
        return f"https://{STORAGE_ACCOUNT_NAME}.blob.core.windows.net/{BLOB_CONTAINER_NAME}/{blob_name}"


# -----------------------------
# Funciones auxiliares API
# -----------------------------
def update_request(id: int, status: str, url: str = None) -> dict:
    payload = {"status": status, 
               "id": id, 
               "url": url}
    
    print(payload)
    response = requests.put(f"{DOMAIN}/api/pokemon/request", json=payload)
    return response.json()

def get_request(id: int) -> dict:
    response = requests.get(f"{DOMAIN}/api/pokemon/request/{id}")
    return response.json()


app = func.FunctionApp()

@app.queue_trigger(arg_name="azqueue", 
                   queue_name="queue-pokemonproject-dev",
                    connection="QueueAzureWebJobsStorage") 

def QueueTriggerPokemonReport(azqueue: func.QueueMessage):
    body = azqueue.get_body().decode("utf-8")
    record = json.loads(body)
    id = record[0]["p_new_id"]

    update_request(id, "En proceso")

    request_data = get_request(id)
    pokemon_type = request_data[0]["type"]
    sample_size = request_data[0].get("samplesize") 

    report_generator = PokemonReportGenerator(pokemon_type)
    enriched_list = report_generator.build_enriched_list()

    if sample_size is not None:
        try:
            sample_size = int(sample_size)
            if 0 < sample_size < len(enriched_list):
                enriched_list = random.sample(enriched_list, sample_size)
                print(f"Usando una muestra de {sample_size} pokemons.")
                print(f"Lista de pokemons: {enriched_list}")
        except (ValueError, TypeError):
            logger.warning(f"sample_size inválido: {sample_size}, usando lista completa")

    csv_bytes = report_generator.generate_csv_bytes(enriched_list)

    blob_name = f"poke_reporte_{id}.csv"
    uploader = AzureBlobUploader()
    uploader.upload_blob(blob_name, csv_bytes)
    blob_url = uploader.build_blob_url(blob_name)

    update_request(id, "Finalizado", blob_url)
    logger.info(f"Reporte {blob_name} generado y subido correctamente con un tamanio de {sample_size}.")