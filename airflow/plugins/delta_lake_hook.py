"""
Plugin: delta_lake_hook
Descrição: Hook customizado para interagir com Delta tables armazenadas no MinIO.
           Fornece operações de listagem, leitura de metadados e verificação de
           existência de Delta tables a partir de um bucket S3-compatible (MinIO).

Uso:
    hook = DeltaLakeHook(
        minio_endpoint="http://minio:9000",
        access_key="minioadmin",
        secret_key="minioadmin123",
    )
    tables = hook.list_delta_tables(bucket="lakehouse")
    metadata = hook.get_table_metadata(bucket="lakehouse", prefix="bronze/ibge/localidades/")
"""

from __future__ import annotations

import json
import logging
import re
from typing import Any

import boto3
from botocore.exceptions import ClientError

from airflow.hooks.base import BaseHook

log = logging.getLogger(__name__)


class DeltaLakeHook(BaseHook):
    """Hook para interagir com Delta tables armazenadas no MinIO (S3-compatible).

    Encapsula operações comuns sobre Delta Lake (listagem de tabelas, leitura de
    metadados via _delta_log, verificação de existência e lookup de checkpoints)
    sem necessidade de iniciar uma SparkSession.

    Args:
        minio_endpoint: URL do endpoint MinIO, ex.: "http://minio:9000".
        access_key: Access key do MinIO.
        secret_key: Secret key do MinIO.
    """

    conn_name_attr = "minio_conn_id"
    default_conn_name = "minio_default"
    conn_type = "minio"
    hook_name = "DeltaLakeHook"

    def __init__(
        self,
        minio_endpoint: str,
        access_key: str,
        secret_key: str,
    ) -> None:
        super().__init__()
        self.minio_endpoint = minio_endpoint
        self.access_key = access_key
        self.secret_key = secret_key
        self._client: boto3.client | None = None

    # ------------------------------------------------------------------
    # Interno: cliente boto3 com lazy initialization
    # ------------------------------------------------------------------

    @property
    def client(self) -> Any:
        """Retorna (ou cria) o cliente boto3 S3 para o MinIO.

        Returns:
            Instância boto3.client configurada para o endpoint MinIO.
        """
        if self._client is None:
            self._client = boto3.client(
                "s3",
                endpoint_url=self.minio_endpoint,
                aws_access_key_id=self.access_key,
                aws_secret_access_key=self.secret_key,
            )
        return self._client

    # ------------------------------------------------------------------
    # Métodos públicos
    # ------------------------------------------------------------------

    def list_delta_tables(self, bucket: str) -> list[str]:
        """Lista todas as Delta tables num bucket verificando existência de _delta_log/.

        Percorre todos os prefixos de primeiro nível do bucket. Para cada prefixo
        verifica se existe pelo menos um objeto sob _delta_log/, confirmando que
        se trata de uma Delta table.

        Args:
            bucket: Nome do bucket S3/MinIO a inspecionar.

        Returns:
            Lista de prefixos (paths) das Delta tables encontradas no bucket.
            Exemplo: ["bronze/ibge/localidades/", "silver/ibge/municipios/"]

        Raises:
            RuntimeError: Se a listagem do bucket falhar.
        """
        log.info("Listando Delta tables no bucket '%s'", bucket)
        delta_tables: list[str] = []

        try:
            paginator = self.client.get_paginator("list_objects_v2")
            # Lista prefixos de primeiro nível (camadas: bronze/, silver/, gold/)
            top_pages = paginator.paginate(Bucket=bucket, Delimiter="/")
            layer_prefixes = [
                cp["Prefix"]
                for page in top_pages
                for cp in page.get("CommonPrefixes", [])
            ]

            for layer_prefix in layer_prefixes:
                # Lista subprefixos (datasets dentro de cada camada)
                sub_pages = paginator.paginate(
                    Bucket=bucket, Prefix=layer_prefix, Delimiter="/"
                )
                dataset_prefixes = [
                    cp["Prefix"]
                    for page in sub_pages
                    for cp in page.get("CommonPrefixes", [])
                ]

                for dataset_prefix in dataset_prefixes:
                    delta_log_key = f"{dataset_prefix}_delta_log/"
                    check = self.client.list_objects_v2(
                        Bucket=bucket, Prefix=delta_log_key, MaxKeys=1
                    )
                    if check.get("KeyCount", 0) > 0:
                        delta_tables.append(dataset_prefix)
                        log.debug("Delta table: %s", dataset_prefix)

        except ClientError as exc:
            raise RuntimeError(
                f"Falha ao listar objetos no bucket '{bucket}': {exc}"
            ) from exc

        log.info("Total de Delta tables encontradas em '%s': %d", bucket, len(delta_tables))
        return delta_tables

    def get_table_metadata(self, bucket: str, prefix: str) -> dict[str, Any]:
        """Retorna metadados de uma Delta table: versão atual, número de arquivos e tamanho.

        Lê o arquivo de commit mais recente em _delta_log/ para extrair informações
        de metadados. Complementa com contagem de arquivos Parquet e tamanho total.

        Args:
            bucket: Nome do bucket S3/MinIO.
            prefix: Prefixo da Delta table, ex.: "bronze/ibge/localidades/".
                    Pode ou não terminar com "/".

        Returns:
            Dicionário com as chaves:
                - current_version (int): Versão atual da table.
                - parquet_files (int): Número de arquivos .parquet ativos.
                - total_size_bytes (int): Tamanho total dos arquivos .parquet em bytes.
                - total_size_mb (float): Idem em megabytes.
                - last_modified (str | None): ISO timestamp do arquivo mais recente.

        Raises:
            RuntimeError: Se não for possível acessar o _delta_log/.
        """
        if not prefix.endswith("/"):
            prefix = prefix + "/"

        log.info("Lendo metadados da Delta table: s3://%s/%s", bucket, prefix)

        metadata: dict[str, Any] = {
            "prefix": prefix,
            "current_version": -1,
            "parquet_files": 0,
            "total_size_bytes": 0,
            "total_size_mb": 0.0,
            "last_modified": None,
        }

        # 1. Versão atual via _delta_log/
        delta_log_prefix = f"{prefix}_delta_log/"
        try:
            paginator = self.client.get_paginator("list_objects_v2")
            log_pages = paginator.paginate(Bucket=bucket, Prefix=delta_log_prefix)
            json_versions = []
            for page in log_pages:
                for obj in page.get("Contents", []):
                    key = obj["Key"]
                    # Arquivos de versão: 0000000000.json (10 dígitos)
                    if re.search(r"/\d{20}\.json$", key):
                        try:
                            version_str = key.split("/")[-1].replace(".json", "")
                            json_versions.append(int(version_str))
                        except ValueError:
                            pass
            if json_versions:
                metadata["current_version"] = max(json_versions)
        except ClientError as exc:
            log.warning("Não foi possível ler _delta_log/ para %s: %s", prefix, exc)

        # 2. Contagem de arquivos Parquet e tamanho total
        try:
            data_pages = paginator.paginate(Bucket=bucket, Prefix=prefix)
            last_modified = None
            for page in data_pages:
                for obj in page.get("Contents", []):
                    if obj["Key"].endswith(".parquet"):
                        metadata["parquet_files"] += 1
                        metadata["total_size_bytes"] += obj.get("Size", 0)
                        obj_modified = obj.get("LastModified")
                        if obj_modified and (
                            last_modified is None or obj_modified > last_modified
                        ):
                            last_modified = obj_modified
            metadata["total_size_mb"] = round(
                metadata["total_size_bytes"] / (1024 * 1024), 2
            )
            if last_modified:
                metadata["last_modified"] = last_modified.isoformat()
        except ClientError as exc:
            log.warning("Não foi possível listar arquivos Parquet para %s: %s", prefix, exc)

        log.info(
            "Metadados %s: versão=%d, arquivos=%d, tamanho=%.2f MB",
            prefix,
            metadata["current_version"],
            metadata["parquet_files"],
            metadata["total_size_mb"],
        )
        return metadata

    def check_table_exists(self, bucket: str, prefix: str) -> bool:
        """Verifica se uma Delta table existe no caminho especificado.

        Uma Delta table é considerada existente se houver pelo menos um objeto
        sob <prefix>/_delta_log/.

        Args:
            bucket: Nome do bucket S3/MinIO.
            prefix: Prefixo da Delta table.

        Returns:
            True se a Delta table existir, False caso contrário.
        """
        if not prefix.endswith("/"):
            prefix = prefix + "/"

        delta_log_prefix = f"{prefix}_delta_log/"
        try:
            response = self.client.list_objects_v2(
                Bucket=bucket, Prefix=delta_log_prefix, MaxKeys=1
            )
            exists = response.get("KeyCount", 0) > 0
            log.info(
                "check_table_exists s3://%s/%s → %s",
                bucket, prefix, exists,
            )
            return exists
        except ClientError as exc:
            log.warning(
                "Erro ao verificar existência da tabela s3://%s/%s: %s",
                bucket, prefix, exc,
            )
            return False

    def get_latest_checkpoint(self, bucket: str, prefix: str) -> int:
        """Retorna a versão do último checkpoint da Delta table.

        Checkpoints são identificados por arquivos com extensão .checkpoint.parquet
        ou pelo arquivo _last_checkpoint em _delta_log/.

        Args:
            bucket: Nome do bucket S3/MinIO.
            prefix: Prefixo da Delta table.

        Returns:
            Número da versão do último checkpoint, ou -1 se não houver checkpoint.

        Raises:
            RuntimeError: Se ocorrer erro ao acessar o _delta_log/.
        """
        if not prefix.endswith("/"):
            prefix = prefix + "/"

        last_checkpoint_key = f"{prefix}_delta_log/_last_checkpoint"

        # Tenta ler _last_checkpoint (arquivo JSON com versão do checkpoint)
        try:
            response = self.client.get_object(
                Bucket=bucket, Key=last_checkpoint_key
            )
            content = json.loads(response["Body"].read())
            version = int(content.get("version", -1))
            log.info(
                "Último checkpoint de s3://%s/%s: versão %d",
                bucket, prefix, version,
            )
            return version
        except ClientError as exc:
            error_code = exc.response["Error"]["Code"]
            if error_code in ("NoSuchKey", "404"):
                log.debug("_last_checkpoint não encontrado para %s, inferindo via listing.", prefix)
            else:
                raise RuntimeError(
                    f"Erro ao ler _last_checkpoint para s3://{bucket}/{prefix}: {exc}"
                ) from exc

        # Fallback: infere o checkpoint mais recente via listing de .checkpoint.parquet
        delta_log_prefix = f"{prefix}_delta_log/"
        try:
            paginator = self.client.get_paginator("list_objects_v2")
            pages = paginator.paginate(Bucket=bucket, Prefix=delta_log_prefix)
            checkpoint_versions = []
            for page in pages:
                for obj in page.get("Contents", []):
                    key = obj["Key"]
                    # Padrão: 0000000000000000001.checkpoint.parquet
                    match = re.search(r"/(\d+)\.checkpoint\.parquet$", key)
                    if match:
                        checkpoint_versions.append(int(match.group(1)))

            if checkpoint_versions:
                latest = max(checkpoint_versions)
                log.info(
                    "Checkpoint inferido via listing para s3://%s/%s: versão %d",
                    bucket, prefix, latest,
                )
                return latest

            log.info("Nenhum checkpoint encontrado para s3://%s/%s", bucket, prefix)
            return -1

        except ClientError as exc:
            raise RuntimeError(
                f"Erro ao listar _delta_log/ para s3://{bucket}/{prefix}: {exc}"
            ) from exc
