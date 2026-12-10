import os
import boto3
from botocore.config import Config
import pymupdf


def build_sample_pdf() -> bytes:
    doc = pymupdf.open()
    page1 = doc.new_page()
    page1.insert_text(
        (50, 72),
        (
            "Manual Operacional VTX - Arquitetura RAG\n\n"
            "O pipeline offline usa Apache Airflow com Dynamic Task Mapping para processar "
            "documentos do MinIO, aplicar deduplicacao por hash SHA-256 e atualizar vetores "
            "de 1536 dimensoes no PostgreSQL com indice HNSW."
        ),
    )
    page2 = doc.new_page()
    page2.insert_text(
        (50, 72),
        (
            "Politica de Isolamento Multi-Tenant\n\n"
            "Todas as consultas executadas pela role vtx_app exigem app.current_tenant "
            "configurado via Row-Level Security (RLS) antes da busca hibrida RRF."
        ),
    )
    return doc.tobytes()


def main() -> None:
    client = boto3.client(
        "s3",
        endpoint_url=os.environ.get("MINIO_ENDPOINT", "http://minio:9000"),
        aws_access_key_id=os.environ["MINIO_ROOT_USER"],
        aws_secret_access_key=os.environ["MINIO_ROOT_PASSWORD"],
        region_name="us-east-1",
        config=Config(s3={"addressing_style": "path"}),
    )
    bucket = os.environ.get("MINIO_BUCKET_RAW", "raw-documents")

    samples = {
        "tenant_alpha/arquitetura_rag.pdf": (build_sample_pdf(), "application/pdf"),
        "tenant_beta/politica_lgpd.md": (
            (
                "# Diretrizes LGPD - Tenant Beta\n\n"
                "Dados pessoais identificaveis (CPF, e-mail e telefone) devem ser mascarados "
                "antes de qualquer exportacao ou indexacao em bases analiticas."
            ).encode("utf-8"),
            "text/markdown",
        ),
    }

    for key, (payload, content_type) in samples.items():
        client.put_object(Bucket=bucket, Key=key, Body=payload, ContentType=content_type)
        print(f"Uploaded s3://{bucket}/{key} ({len(payload)} bytes)")


if __name__ == "__main__":
    main()
