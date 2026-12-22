"""Versioned canonical business data; transport metadata never enters the hash."""
import hashlib
import json
import re
import unicodedata
from datetime import date
from decimal import Decimal

SCHEMA = 'dbd-company-v1'

def canonical(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(',', ':'), allow_nan=False)

def fingerprint(value):
    return hashlib.sha256(canonical(value).encode('utf-8')).hexdigest()

def profile_hash(profile):
    """Return a stable hash for the source profile object only."""
    if not isinstance(profile, dict) or not profile:
        raise ValueError('Profile must be a non-empty object')
    return fingerprint(profile)

def clean(value):
    if isinstance(value, str):
        return unicodedata.normalize('NFC', value).strip()
    if isinstance(value, dict): return {k: clean(v) for k, v in value.items()}
    if isinstance(value, list): return [clean(v) for v in value]
    return value

def normalize(raw, tax_id):
    if not re.fullmatch(r'[0-9]{13}', tax_id): raise ValueError('Invalid tax ID')
    rows = raw.get('contents', [])
    matches = [row for row in rows if row.get('jpNo') == tax_id]
    if len(matches) != 1: raise ValueError('Expected one exact company match')
    details = raw.get('details', {})
    profile = details.get('profile')
    if not isinstance(profile, dict) or not profile:
        raise ValueError('Missing profile')
    if profile.get('jpNo') not in (None, tax_id): raise ValueError('Profile identity mismatch')
    for key in ('committees', 'sign_committees'):
        if not isinstance(details.get(key), list): raise ValueError('Missing section: ' + key)
    company = clean({**matches[0], **profile})
    if company.get('capAmt') is not None:
        amount = Decimal(str(company['capAmt']).replace(',', ''))
        if not amount.is_finite(): raise ValueError('Invalid capital amount')
        company['capAmt'] = format(amount.normalize(), 'f')
    value = company.get('regDate')
    if value:
        parts = value[:3] if isinstance(value, list) else str(value).split('T')[0].split('-')
        year, month, day = map(int, parts)
        company['regDate'] = date(year - 543 if year >= 2400 else year, month, day).isoformat()
    # Director order is not a business change; sign clauses retain source order.
    return {'schema_version': SCHEMA, 'company': company,
            'committees': sorted(clean(details['committees']), key=canonical),
            'sign_committees': clean(details['sign_committees'])}
