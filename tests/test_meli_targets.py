import sys
from datetime import date, timedelta
from pathlib import Path

import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / 'src'))

import load  # noqa: E402
import main  # noqa: E402

TARGET = {'brand': 'Tesla', 'line': 'Model Y', 'slug': 'tesla', 'url': 'https://carros.mercadolibre.com.co/tesla'}


def card(i, price='100000000', track='a'):
    return {'product': f'Tesla Model Y {i}', 'price': price, 'years': '2026', 'kilometraje': '1.500 Km',
            'link': f'https://carro.mercadolibre.com.co/MCO-{i}-tesla-_JM#tracking_id={track}',
            'locations': 'Bogotá - Bogotá D.C.', '_created': 'x'}


def detail(i):
    return {'json_ld': {'sku': f'MCO{i}', 'color': 'Rojo', 'numberOfDoors': 4},
            'specs': {'Año': '2026', 'Marca': 'Tesla', 'Modelo': 'Model Y'}, 'description': f'aviso {i}'}


@pytest.fixture
def world(monkeypatch, tmp_path):
    """In-memory S3 and a scraper API answering ``world.listing`` like the real one."""
    class World:
        s3, listing, asked = {}, [], []
    World.s3, World.asked = {}, []

    def scrape(known_ids=None, **_):
        World.asked.append(known_ids)
        out = []
        for i, price in World.listing:
            new = known_ids is None or str(i) not in known_ids
            row = card(i, price, track=str(len(World.asked)))
            if known_ids is not None:
                row['is_new'] = new
            out.append({**row, **(detail(i) if new else {})})
        return out

    def upload(file_name, bucket_name, object_name):
        World.s3[object_name] = pd.read_parquet(file_name)

    monkeypatch.setattr(main, 'get_data_from_api', scrape)
    monkeypatch.setattr(main, 'upload_to_s3', upload)
    monkeypatch.setattr(load, 'read_s3_parquet', lambda key, **_: World.s3.get(key))
    return World


def today_key(prefix='carros'):
    return f'{prefix}/data_{date.today()}_meli_tesla.parquet'


def store_as_yesterday(world):
    yesterday = date.today() - timedelta(days=1)
    df = world.s3.pop(today_key())
    df['_created'] = yesterday
    world.s3[f'carros/data_{yesterday}_meli_tesla.parquet'] = df


def run(world, listing, **kw):
    world.listing = listing
    main._process_meli_target(TARGET, **kw)
    return world.s3.get(today_key(kw.get('prefix', 'carros')))


def test_known_ads_keep_their_details_with_todays_price_date_and_link(world):
    run(world, [(1, '100000000'), (2, '120000000')])
    store_as_yesterday(world)
    df = run(world, [(1, '95000000'), (2, '120000000'), (3, '130000000')]).set_index('id')
    assert sorted(world.asked[-1]) == ['1', '2']
    assert len(df) == 3
    assert df.loc[1, 'price'] == 95000000
    assert df.loc[1, '_created'] == date.today()
    assert 'tracking_id=2' in df.loc[1, 'link']
    assert (df['color'] == 'Rojo').all() and (df['sku'] == [f'MCO{i}' for i in df.index]).all()
    assert df.loc[1, 'description'] == 'aviso 1' and df.loc[3, 'description'] == 'aviso 3'
    assert 'is_new' not in df.columns


def test_a_day_without_new_ads_writes_the_same_columns_and_types(world):
    first = run(world, [(1, '100000000'), (2, '120000000')])
    store_as_yesterday(world)
    df = run(world, [(1, '100000000'), (2, '120000000')])
    assert list(df.columns) == list(first.columns)
    assert df.dtypes.equals(first.dtypes)


def test_an_ad_no_longer_listed_is_not_carried_forward(world):
    run(world, [(1, '100000000'), (2, '120000000')])
    store_as_yesterday(world)
    assert run(world, [(2, '120000000')])['id'].tolist() == [2]


def test_first_run_and_deep_seed_download_everything(world):
    run(world, [(1, '100000000')])
    assert world.asked[-1] is None
    assert len(run(world, [(1, '100000000')], pages='all', prefix='initial_load')) == 1
    assert world.asked[-1] is None
