"""Fasecolda's Guía de Valores: the reference prices car_predict_co matches to its catalog.

Runs monthly (EventBridge rule etl-scraper-fasecolda, {"source": "fasecolda"}). It downloads here rather than through
the scraper API like the other sources: the guide is bigger than the 6 MB a Lambda may return.
The current file is only replaced by a download that looks complete (see ``problems``).
"""
import io
import logging
import os
from datetime import datetime

import boto3
import pandas as pd
import requests

HOST = 'https://guiadevalores.fasecolda.com/apifasecolda'
APP = 'https://d2eqscyubtix40.cloudfront.net'
BUCKET = 'scraper-meli'
KEY = 'fasecolda/fasecolda_liviano_pasajeros.parquet'   # car_predict_co/conf/aws/catalog/cars/overrides.yml
CATEGORIES = (1, 2)     # Liviano Pasajeros, Liviano Carga (pickups: Hilux, Frontier, Amarok...)
PAGE_SIZE = 500
MIN_SIZE = 0.8          # vehicles per category, against the current file
MAX_PRICE_MOVE = 0.15   # median, against the current file


def _download() -> list[dict]:
    session = requests.Session()
    # FASECOLDA_USER / FASECOLDA_PASS are stored already url-encoded: a dict here would encode them twice
    token = session.post(
        f'{HOST}/token', timeout=30, headers={'Content-Type': 'application/x-www-form-urlencoded'},
        data=f"grant_type=password&username={os.environ['FASECOLDA_USER']}&password={os.environ['FASECOLDA_PASS']}")
    token.raise_for_status()
    session.headers.update({'Authorization': f"bearer {token.json()['access_token']}", 'Accept': 'application/json',
                            'Origin': APP, 'Referer': f'{APP}/search'})
    vehicles = {}
    for category in CATEGORIES:
        page = pages = 1
        while page <= pages:
            r = session.get(f'{HOST}/api/avanzada/getbusquedaavanzada/', timeout=60, params={
                'CategoriaId': category, 'EstadoId': 1, 'PageSize': PAGE_SIZE, 'PageNumber': page})
            r.raise_for_status()
            data = r.json()
            pages = data.get('totalPages', 1)
            for v in data.get('items', []):
                if v.get('codigo'):
                    vehicles.setdefault(v['codigo'], v)
            page += 1
    return list(vehicles.values())


def _flatten(raw_records: list[dict]) -> list[dict]:
    """
    Expande cada vehículo a una fila por (codigo, año, estado).
    valor_miles_cop: valor en miles de COP (32500 = $32,500,000 COP).
    """
    now = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
    rows = []

    for v in raw_records:
        valor_modelo = v.get('valorModelo', [])
        if not valor_modelo:
            continue

        fotos = v.get('codigoFoto', [])
        image_url = (
            f'https://guiadevalores.fasecolda.com/ConsultaFotos/{fotos[0]["nombre"]}'
            if fotos else None
        )

        base = {
            # Identificación
            'codigo':                  v.get('codigo'),
            'homolo_codigo':           v.get('homoloCodigo'),   # código CH del card
            'marca':                   v.get('marca'),
            'clase':                   v.get('clase'),
            'referencia_uno':          v.get('referenciaUno'),
            'referencia_dos':          v.get('referenciaDos'),
            'referencia_tres':         v.get('referenciaTres'),
            # Clasificación
            'categoria':               v.get('categoria'),
            'tipologia':               v.get('tipologia'),
            'servicio':                v.get('servicio'),
            'nacionalidad':            v.get('nacionalidad'),
            'segmento_tamano':         v.get('segmentoTamaño'),
            'segmento_cilindraje':     v.get('segmentoCilindraje'),
            # Motor y mecánica
            'combustible':             v.get('combustible'),
            'cilindraje':              v.get('cilindraje'),
            'potencia':                v.get('potencia'),
            'tipo_caja':               v.get('tipoCaja'),
            'transmision':             v.get('transmision'),
            'traccion':                v.get('traccion'),
            'frenos':                  v.get('frenos'),
            'sistema_alimentacion':    v.get('sistemaAlimentacion'),
            'suspension_trasera':      v.get('suspensiontrasera'),
            'tipo_direccion':          v.get('tipoDireccion'),
            'tipo_faros':              v.get('tipoFaros'),
            # Dimensiones y capacidad
            'puertas':                 v.get('puertas'),
            'capacidad_pasajeros':     v.get('capacidadPasajeros'),
            'capacidad_carga':         v.get('capacidadCarga'),
            'peso':                    v.get('peso'),
            'ejes':                    v.get('ejes'),
            # Equipamiento
            'aire_acondicionado':      v.get('aireAcondicionadoMostrar'),
            'tipo_aire_acondicionado': v.get('tipoAireAcondicionado'),
            'abs':                     v.get('absMostrar'),
            'airbags':                 v.get('airbags'),
            'sunroof':                 v.get('sunroofMostrar'),
            'camara_reversa':          v.get('camaraReversaMostrar'),
            'exploradoras':            v.get('exploradorasMostrar'),
            'sensores':                v.get('sensoresMostrar'),
            'tapiceria_cuero':         v.get('tapiceriaCueroMostrar'),
            'sillas_electricas':       v.get('sillasElectricas'),
            'vidrios_electricos':      v.get('vidriosElectricos'),
            'espejos_electricos':      v.get('espejosElectricos'),
            'tacometro':               v.get('tacometro'),
            # Precio base
            'bcpp':                    v.get('bcpp'),           # precio base en miles COP
            # Imagen
            'image_url':               image_url,
            '_created':                now,
        }

        for vm in valor_modelo:
            row = {**base}
            row['año']             = vm.get('modelo')   # '2023'
            row['estado']          = vm.get('estado')   # 'NUEVO' / 'USADO'
            row['valor_miles_cop'] = vm.get('valor')    # 32500.0 → $32,500,000 COP
            rows.append(row)

    return rows


def problems(new: pd.DataFrame, old: pd.DataFrame) -> list[str]:
    """Why this download must not replace the current guide; empty when it may."""
    if new.empty:
        return ['empty download']
    missing = [c for c in old.columns if c not in new.columns]
    if missing:
        return [f'missing columns {missing}']
    before, after = old.groupby('categoria').codigo.nunique(), new.groupby('categoria').codigo.nunique()
    out = [f'{cat}: {after.get(cat, 0)} vehicles, had {n}' for cat, n in before.items() if after.get(cat, 0) < n * MIN_SIZE]
    keys = ['codigo', 'año', 'estado']
    both = new.drop_duplicates(keys).merge(old.drop_duplicates(keys), on=keys, suffixes=('', '_old'))
    both = both[(both.valor_miles_cop > 0) & (both.valor_miles_cop_old > 0)]
    if both.empty:
        return out + ['no vehicle in common with the current guide']
    move = float((both.valor_miles_cop / both.valor_miles_cop_old).median() - 1)
    logging.info(f'fasecolda: {len(new)} rows, {new.codigo.nunique()} vehicles, median price move {move:+.1%}')
    if abs(move) > MAX_PRICE_MOVE:
        out.append(f'median price moved {move:+.1%}')
    return out


def refresh(upload: bool = True) -> str:
    s3 = boto3.client('s3')
    old = pd.read_parquet(io.BytesIO(s3.get_object(Bucket=BUCKET, Key=KEY)['Body'].read()))
    new = pd.DataFrame(_flatten(_download()))
    found = problems(new, old)
    if found:
        raise RuntimeError('guide NOT replaced: ' + '; '.join(found))
    summary = f'{len(new)} rows, {new.codigo.nunique()} vehicles'
    if not upload:
        return f'{summary}, not uploaded'
    buf = io.BytesIO()
    new.to_parquet(buf, index=False)
    for key in (f'fasecolda/guia_valores_{datetime.now():%Y-%m-%d}.parquet', KEY):
        s3.put_object(Bucket=BUCKET, Key=key, Body=buf.getvalue())
    return summary
