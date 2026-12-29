import logging
from dotenv import load_dotenv
load_dotenv(override=True)
from extract import get_data_from_api, get_carroya_data, get_usados_renting_data, get_vendetunave_data, get_motor_data, get_autocosmos_data, get_elpais_data, get_autonal_data, get_facebook_data
from transform import transform_json_to_df, fill_known_meli_details, transform_carroya_to_df, transform_usados_renting_to_df, transform_vendetunave_to_df, transform_autocosmos_to_df, transform_elpais_to_df, transform_autonal_to_df, transform_facebook_to_df
from datetime import datetime
from load import upload_to_s3, get_stored_rows, get_stored_skus, read_s3_parquet
import pandas as pd
import argparse

# Set up logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

def main(product):
    try:
        raw_data = get_data_from_api(num_search_pages=6, product=product)
        transformed_data = transform_json_to_df(raw_data)
        now = datetime.now().date()
        transformed_data['_created'] = now
        transformed_data['source'] = 'meli'
        file_name = '/tmp/data.parquet'
        transformed_data.to_parquet(file_name, index=False)
        upload_to_s3(file_name, bucket_name='scraper-meli', object_name=f'carros/data_{now}_meli.parquet')
        logging.info(f"Data processed successfully for product: {product}")
    except Exception as e:
        logging.error(f"An error occurred while processing data for product: {product}. Error: {str(e)}")


# Targeted EV/hybrid models that never show up in the generic `carros` browse.
MELI_TARGETS_PAGES = 2       # these models are rare: 2 pages (~100 listings) each is plenty
MELI_TARGETS_ITEMS = 'all'   # keep every card on the page (a MeLi page holds ~48)
MELI_TARGETS_KNOWN_DAYS = 14 # ads stored in this window reuse their details instead of downloading them again
MIN_PRICE = 5_000_000        # below this a listing is a part/toy/typo, not a real car
MAX_PRICE = 2_000_000_000
MIN_YEAR, MAX_YEAR = 1990, datetime.now().year + 1


def _process_meli_target(t, pages=MELI_TARGETS_PAGES, prefix='carros'):
    """Scrape ONE target, clean it and load its own dated parquet.
    Daily per-model runs use ``pages=2`` into ``carros/`` (one small isolated Lambda
    invocation each, so a slow/walled model never eats another's 15-min budget). The manual
    deep seed (see initial_load.py) uses ``pages='all'`` into ``initial_load/`` to grab every
    currently-listed unit at once. Each writes a distinct object
    (`<prefix>/data_<date>_meli_<slug>.parquet`), so a rerun overwrites only itself.

    Nearly every listing of a daily run was already there the day before, so the daily runs only
    download the detail page of the new ones; the rest reuse the stored details with today's price and
    date (training needs the date an ad was last seen, so they cannot just be skipped)."""
    now = datetime.now().date()
    stored = get_stored_rows(f"meli_{t['slug']}", days=MELI_TARGETS_KNOWN_DAYS, today=now) \
        if prefix == 'carros' else None
    known_ids = stored['id'].astype(str).tolist() if stored is not None else None
    rows = get_data_from_api(num_search_pages=pages,
                             product='carros', items=MELI_TARGETS_ITEMS, url=t['url'], known_ids=known_ids)
    logging.info(f"meli_target {t['slug']}: {t['brand']} {t['line']} -> {len(rows)} listings, "
                 f"{sum(1 for r in rows if isinstance(r, dict) and r.get('is_new') is False)} already stored "
                 f"({t['url']})")
    clean_rows = []
    for row in rows:
        if isinstance(row, dict):
            row.setdefault('json_ld', None)   # transform needs these columns to exist
            row.setdefault('specs', None)
            clean_rows.append(row)
    if not clean_rows:
        logging.warning(f"meli_target {t['slug']}: no listings returned")
        return

    df = fill_known_meli_details(transform_json_to_df(clean_rows), stored)
    df['_created'] = now
    df['source'] = 'meli'

    # Drop junk (no price / no year / out of range) then dedup within this run
    # (cross-day repeats are deduped downstream by link/sku).
    before = len(df)
    df = df[df['price'].between(MIN_PRICE, MAX_PRICE) & df['year'].between(MIN_YEAR, MAX_YEAR)]
    df = df.drop_duplicates(subset='link', keep='first')
    if 'sku' in df.columns:
        df = df.drop_duplicates(subset='sku', keep='first')
    logging.info(f"meli_target {t['slug']}: {before} rows -> {len(df)} after filtering/dedup")
    if df.empty:
        logging.warning(f"meli_target {t['slug']}: nothing left after filtering")
        return

    _log_target_counts(df)

    file_name = f"/tmp/data_meli_{t['slug']}.parquet"
    df.to_parquet(file_name, index=False)
    upload_to_s3(file_name, bucket_name='scraper-meli',
                 object_name=f"{prefix}/data_{now}_meli_{t['slug']}.parquet")
    logging.info(f"Data processed successfully for meli_target {t['slug']}: {len(df)} records "
                 f"-> {prefix}/")


def main_meli_target(slug):
    """Run a single EV/hybrid target by its slug (see meli_targets.TARGETS).
    This is what each per-model EventBridge rule invokes: `{"source":"meli_target","target":"<slug>"}`."""
    try:
        from meli_targets import TARGETS
        t = next((x for x in TARGETS if x['slug'] == slug), None)
        if t is None:
            logging.error(f"meli_target: unknown target slug '{slug}'. "
                          f"Known: {[x['slug'] for x in TARGETS]}")
            return
        _process_meli_target(t)
    except Exception as e:
        logging.error(f"An error occurred while processing meli_target '{slug}'. Error: {str(e)}")


def main_meli_targets():
    """Run every target (manual / backfill convenience). Each still writes its own
    per-slug parquet, exactly as the scheduled per-model runs do."""
    from meli_targets import TARGETS
    for t in TARGETS:
        try:
            _process_meli_target(t)
        except Exception as e:
            logging.error(f"meli_targets: target '{t['slug']}' failed. Error: {str(e)}")


def _log_target_counts(df):
    """Acceptance report: count by brand / line / year of what was collected."""
    counts = (df.groupby(['vehicle_brand', 'vehicle_line', 'year'])
              .size().reset_index(name='n').sort_values('n', ascending=False))
    logging.info("meli_targets counts (brand | line | year | n):")
    for _, r in counts.iterrows():
        flag = '  <-- only %d, thin' % r['n'] if r['n'] < 4 else ''
        logging.info(f"  {r['vehicle_brand']} | {r['vehicle_line']} | {r['year']} | {r['n']}{flag}")


def main_carroya():
    try:
        raw_data = get_carroya_data(num_search_pages=10)
        transformed_data = transform_carroya_to_df(raw_data)
        now = datetime.now().date()
        transformed_data['_created'] = now
        transformed_data['source'] = 'carroya'
        file_name = '/tmp/data_carroya.parquet'
        transformed_data.to_parquet(file_name, index=False)
        upload_to_s3(file_name, bucket_name='scraper-meli', object_name=f'carros/data_{now}_carroya.parquet')
        logging.info("Data processed successfully for carroya")
    except Exception as e:
        logging.error(f"An error occurred while processing carroya data. Error: {str(e)}")

def main_usados_renting():
    try:
        raw_data = get_usados_renting_data(num_search_pages=5)
        transformed_data = transform_usados_renting_to_df(raw_data)
        now = datetime.now().date()
        transformed_data['_created'] = now
        transformed_data['source'] = 'usados_renting'
        file_name = '/tmp/data_usados_renting.parquet'
        transformed_data.to_parquet(file_name, index=False)
        upload_to_s3(file_name, bucket_name='scraper-meli', object_name=f'carros/data_{now}_usados_renting.parquet')
        logging.info("Data processed successfully for usados_renting")
    except Exception as e:
        logging.error(f"An error occurred while processing usados_renting data. Error: {str(e)}")


def main_vendetunave():
    try:
        raw_data = get_vendetunave_data(num_search_pages="all")
        transformed_data = transform_vendetunave_to_df(raw_data)
        now = datetime.now().date()
        transformed_data['_created'] = now
        transformed_data['source'] = 'vendetunave'
        file_name = '/tmp/data_vendetunave.parquet'
        transformed_data.to_parquet(file_name, index=False)
        upload_to_s3(file_name, bucket_name='scraper-meli', object_name=f'carros/data_{now}_vendetunave.parquet')
        logging.info("Data processed successfully for vendetunave")
    except Exception as e:
        logging.error(f"An error occurred while processing vendetunave data. Error: {str(e)}")


def main_autocosmos():
    try:
        raw_data = get_autocosmos_data(num_search_pages=2)
        transformed_data = transform_autocosmos_to_df(raw_data)
        now = datetime.now().date()
        transformed_data['_created'] = now
        transformed_data['source'] = 'autocosmos'
        file_name = '/tmp/data_autocosmos.parquet'
        transformed_data.to_parquet(file_name, index=False)
        upload_to_s3(file_name, bucket_name='scraper-meli', object_name=f'carros/data_{now}_autocosmos.parquet')
        logging.info(f"Data processed successfully for autocosmos: {len(transformed_data)} records")
    except Exception as e:
        logging.error(f"An error occurred while processing autocosmos data. Error: {str(e)}")


def main_elpais():
    try:
        raw_data = get_elpais_data(num_search_pages=2)
        transformed_data = transform_elpais_to_df(raw_data)
        now = datetime.now().date()
        transformed_data['_created'] = now
        transformed_data['source'] = 'elpais'
        file_name = '/tmp/data_elpais.parquet'
        transformed_data.to_parquet(file_name, index=False)
        upload_to_s3(file_name, bucket_name='scraper-meli', object_name=f'carros/data_{now}_elpais.parquet')
        logging.info(f"Data processed successfully for elpais: {len(transformed_data)} records")
    except Exception as e:
        logging.error(f"An error occurred while processing elpais data. Error: {str(e)}")


def main_autonal():
    try:
        raw_data = get_autonal_data(num_search_pages="all")
        transformed_data = transform_autonal_to_df(raw_data)
        now = datetime.now().date()
        transformed_data['_created'] = now
        transformed_data['source'] = 'autonal'
        file_name = '/tmp/data_autonal.parquet'
        transformed_data.to_parquet(file_name, index=False)
        upload_to_s3(file_name, bucket_name='scraper-meli', object_name=f'carros/data_{now}_autonal.parquet')
        logging.info(f"Data processed successfully for autonal: {len(transformed_data)} records")
    except Exception as e:
        logging.error(f"An error occurred while processing autonal data. Error: {str(e)}")


# Each run reaches back ~2-6 days and consecutive runs overlap; ids stored in this window skip the detail page.
FACEBOOK_KNOWN_DAYS = 14


def main_facebook():
    try:
        now = datetime.now().date()
        object_name = f'carros/data_{now}_facebook.parquet'
        known_ids = get_stored_skus('facebook', days=FACEBOOK_KNOWN_DAYS, today=now)
        logging.info(f"facebook: {len(known_ids)} ids already stored in the last {FACEBOOK_KNOWN_DAYS} days")
        raw_data = get_facebook_data(known_ids=known_ids)
        new_data = [row for row in raw_data if row.get('is_new')]   # known ones are already in S3
        if not new_data:
            logging.info(f"facebook: no new listings ({len(raw_data)} returned, all known)")
            return
        transformed_data = transform_facebook_to_df(new_data)
        transformed_data['_created'] = now
        transformed_data['source'] = 'facebook'
        # A second run on the same day only brings what the first one did not store: add to its file
        earlier = read_s3_parquet(object_name)
        if earlier is not None:
            transformed_data = pd.concat([earlier, transformed_data], ignore_index=True) \
                .drop_duplicates(subset='sku', keep='last')
        file_name = '/tmp/data_facebook.parquet'
        transformed_data.to_parquet(file_name, index=False)
        upload_to_s3(file_name, bucket_name='scraper-meli', object_name=object_name)
        logging.info(f"Data processed successfully for facebook: {len(new_data)} new records, "
                     f"{len(transformed_data)} in {object_name}")
    except Exception as e:
        logging.error(f"An error occurred while processing facebook data. Error: {str(e)}")


def main_motor():
    try:
        import pandas as pd
        result = get_motor_data()
        now = datetime.now().date()

        for name in ('nuevos', 'usados'):
            data = result.get(name, [])
            if not data:
                logging.warning(f"motor/{name}: sin datos")
                continue
            df = pd.DataFrame(data)
            file_name = f'/tmp/motor_{name}.parquet'
            df.to_parquet(file_name, index=False)
            upload_to_s3(file_name, bucket_name='scraper-meli', object_name=f'motor/{name}_{now}.parquet')
            upload_to_s3(file_name, bucket_name='scraper-meli', object_name=f'motor/{name}_latest.parquet')
            logging.info(f"motor/{name}: {len(df)} filas subidas")

        logging.info(f"Motor data processed successfully — edicion: {result.get('edicion')}")
    except Exception as e:
        logging.error(f"An error occurred while processing motor data. Error: {str(e)}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Process data for a specific product.")
    parser.add_argument("product", help="The product to process (e.g., Carros)")
    args = parser.parse_args()

    main(args.product)
