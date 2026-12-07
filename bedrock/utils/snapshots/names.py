import typing as ta

SnapshotName = ta.Literal[
    "E_USA_ES",  # ceda EmissionsSource x industries (AR6 kg CO2e)
    "E_USA_GAS",  # 7 GHG x industries (former E_USA_ES content)
    "E_USA_ES_LONG",  # source x gas x sector (kg + AR5/AR6 CO2e)
    "B_USA",
    "Adom_USA",
    "Aimp_USA",
    "scaled_q_USA",
    "y_nab_USA",
    "ytot_USA",
    "exports_USA",
    "ydom_USA",
    "yimp_USA",
    "import_duty_USA",  # MDTY contained in each commodity's imports (#1356)
    "import_charges_USA",  # freight + insurance in each commodity's imports (#1358)
    "Phi",
    "A_margin",
]

SNAPSHOT_NAMES: ta.List[SnapshotName] = list[SnapshotName](ta.get_args(SnapshotName))
