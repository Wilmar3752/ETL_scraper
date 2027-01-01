import io
from datetime import date, timedelta

import boto3
import pandas as pd
from botocore.exceptions import ClientError
import logging


def upload_to_s3(file_name, bucket_name, object_name=None):
    """Upload a file to an S3 bucket

    :param file_name: File to upload
    :param bucket_name: Bucket to upload to
    :param object_name: S3 object name. If not specified then file_name is used
    :return: True if file was uploaded, else False
    """
    if object_name is None:
        object_name = file_name

    s3_client = boto3.client('s3')
    try:
        response = s3_client.upload_file(file_name, bucket_name, object_name)
    except ClientError as e:
        logging.error(e)
        return False
    return True


def read_s3_parquet(object_name, bucket_name='scraper-meli', columns=None):
    """DataFrame stored at ``object_name``, or None when it does not exist."""
    try:
        body = boto3.client('s3').get_object(Bucket=bucket_name, Key=object_name)['Body'].read()
    except ClientError as e:
        code = e.response['Error']['Code']
        if code not in ('NoSuchKey', 'AccessDenied'):
            raise
        if code == 'AccessDenied':   # also what a missing key returns without s3:ListBucket
            logging.warning(f"Cannot read s3://{bucket_name}/{object_name} (missing, or no s3:GetObject)")
        return None
    return pd.read_parquet(io.BytesIO(body), columns=columns)


def get_stored_rows(source, days, today=None, bucket_name='scraper-meli'):
    """Latest stored row of each ``id`` in the daily parquets of ``source`` from the last ``days`` days
    (None when there are none). Rows whose detail page could not be read are left out."""
    today = today or date.today()
    stored = [read_s3_parquet(f'carros/data_{today - timedelta(days=offset)}_{source}.parquet', bucket_name=bucket_name)
              for offset in range(days)]   # newest first
    stored = [df for df in stored if df is not None and not df.empty]
    if not stored:
        return None
    rows = pd.concat(stored, ignore_index=True)
    return rows[rows['id'].notna() & rows['sku'].notna()].drop_duplicates(subset='id', keep='first')


def get_stored_skus(source, days, today=None, bucket_name='scraper-meli'):
    """``sku`` values in the daily parquets of ``source`` from the last ``days`` days.

    Reads the keys by date instead of listing the prefix, so the Lambda only needs s3:GetObject on them.
    A missing day (no run, or nothing new that day) is skipped. Ads stored without their detail page because of their
    price or year (``detail_skipped`` in specs_extra) are left out, so they are looked at again if the seller fixes it.
    """
    today = today or date.today()
    skus = set()
    for offset in range(days):
        stored = read_s3_parquet(f'carros/data_{today - timedelta(days=offset)}_{source}.parquet',
                                 bucket_name=bucket_name, columns=['sku', 'specs_extra'])
        if stored is not None:
            stored = stored[~stored['specs_extra'].astype('string').str.contains('"detail_skipped"', na=False)]
            skus.update(stored['sku'].dropna().astype(str))
    return sorted(skus)
