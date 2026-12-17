"""Country names for the codes in ceda's import shares."""

from __future__ import annotations

import pycountry

#: Codes pycountry has no name for, or names differently from ceda.
NAME_OVERRIDES: dict[str, str] = {
    'ROW': 'Rest of the world',
    'RUS': 'Russia',
}


def country_name(code: str) -> str:
    """The full name for an ISO 3166 alpha-3 code; raises for a code with no name.

    pycountry's common name where it has one (``Bolivia``), else its name,
    unless :data:`NAME_OVERRIDES` gives one.
    """
    if code in NAME_OVERRIDES:
        return NAME_OVERRIDES[code]
    country = pycountry.countries.get(alpha_3=code)
    if country is None:
        raise ValueError(f'no country name for {code!r}')
    return str(getattr(country, 'common_name', None) or country.name)
