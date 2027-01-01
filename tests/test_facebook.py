import json
import sys
from datetime import date
from pathlib import Path

import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / 'src'))

import load  # noqa: E402
from transform import _facebook_km, transform_facebook_to_df  # noqa: E402


@pytest.mark.parametrize('text, km', [
    ('144.460 kilómetros', 144_460), ('39mil km', 39_000), ('con 85 mil km .', 85_000),
    ('41.500 KMTS - 2do dueño', 41_500), ('febrero ,94000 km', 94_000), ('183 MIL DE KILÓMETROS', 183_000),
    ('🔻Kilometraje: 83.000 🔻Motor', 83_000), ('📍KM 58.198 📍Cilindraje 1.500', 58_198), ('Km112.000 Full', 112_000),
    ('Kilometraje: *80.000*', 80_000), ('kilometraje 114 mil traspaso', 114_000), ('Recorrido: 79.500', 79_500),
    # the number before the word belongs to something else
    ('Modelo: 2023 Km: 63.156', 63_156), ('Motor 2.500 Km 22.400', 22_400), ('Cilindraje: 1.000 Kilómetraje:80.000', 80_000),
    ('Hyundai tucson 2011 KM 173.000', 173_000), ('110.000 km 1.600 cc', 110_000), ('85.000 km $45.000.000', 85_000),
    ('Mantenimiento cada 10.000 km, recorrido 56.000', 56_000), ('llantas nuevas, 110 mil km', 110_000),
    ('Aproximadamente 8.000 kilómetros', 8_000),
    # not a mileage, or not clear enough
    ('garantía de 5 años o 100.000 km', None), ('kit de embrague para 100 mil kms', None), ('aceite cada 5.000 km', None),
    ('53km originales', None), ('53km 1.600cc', None), ('km 2019', None), ('0 km', None), ('Km: 0 - Bogotá', None),
    ('Km 45.000.000', None), ('km 3118765432', None), ('sin datos', None), (None, None),
])
def test_km_from_text(text, km):
    assert _facebook_km(text) == km


def ad(i, **extra):
    return {'source': 'facebook', 'url': f'https://www.facebook.com/marketplace/item/{i}/', 'ad_id': str(i),
            'title': '2018 Mazda 3', 'price': 50_000_000, 'year': 2018, 'mileage': None, 'city': 'Cali, Valle',
            'published_at': '2027-01-01', 'search_city': 'cali', 'is_new': True, '_created': 'x', **extra}


def test_form_mileage_wins_then_description_then_title():
    df = transform_facebook_to_df([
        ad(1, mileage=20_000, description='Kilometraje: 99.000'),
        ad(2, description='Kilometraje: 99.000', title='Mazda 3 2018 85.000km'),
        ad(3, description='Único dueño', title='Mazda 3 2018 85.000km'),
        ad(4, description='Único dueño'),
    ])
    assert df['mileage'].tolist() == [20_000, 99_000, 85_000, 0]


def test_an_ad_without_detail_is_stored_marked_and_with_the_same_columns():
    full = transform_facebook_to_df([ad(1, brand='Mazda', line='3', description='x')])
    mixed = transform_facebook_to_df([ad(1, brand='Mazda', line='3', description='x'), ad(2, price=0, detail_skipped='price')])
    only = transform_facebook_to_df([ad(2, price=0, detail_skipped='price')])
    assert set(full.columns) == set(mixed.columns) == set(only.columns)
    assert [json.loads(s).get('detail_skipped') for s in mixed['specs_extra']] == [None, 'price']
    assert only[['vehicle_brand', 'year', 'price']].iloc[0].tolist() == ['Mazda', 2018, 0]


def test_ads_without_detail_are_not_known(monkeypatch):
    day = pd.DataFrame({'sku': ['1', '2', '3'],
                        'specs_extra': [json.dumps({'search_city': 'cali'}), json.dumps({'detail_skipped': 'price'}), None]})
    monkeypatch.setattr(load, 'read_s3_parquet', lambda key, bucket_name=None, columns=None: day[columns])
    assert load.get_stored_skus('facebook', days=2, today=date(2027, 1, 2)) == ['1', '3']
