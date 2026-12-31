from os.path import join

import pytest
from hdx.location.adminlevel import AdminLevel
from hdx.utilities.loader import load_yaml

from hdx.scraper.operationalpresence.pipeline import Pipeline


class MockErrorHandler:
    def add_message(self, *args, **kwargs):
        pass


@pytest.fixture
def pipeline():
    rows = [
        # Country, level, p-code, legacy p-code, name, parent
        ("MOZ", 1, "MOZ.001", "MZ01", "Niassa", "MOZ"),
        ("MOZ", 1, "MOZ.002", "MZ02", "Cabo Delgado", "MOZ"),
        ("MOZ", 2, "MOZ.001.001", "MZ0101", "Cidade de Lichinga", "MOZ.001"),
        ("MOZ", 2, "MOZ.002.002", "MZ0202", "Ancuabe", "MOZ.002"),
        ("SOM", 1, "SOM.012", "SO22", "Banadir", "SOM"),
        ("SOM", 2, "SOM.012.008", "SO2208", "Heliwa", "SOM.012"),
        ("SOM", 2, "SOM.012.009", "SO2209", "Hodan", "SOM.012"),
        ("AFG", 1, "AFG.001", "AF01", "Kabul", "AFG"),
        ("AFG", 2, "AFG.001.001", "AF0101", "Kabul", "AFG.001"),
    ]
    headers = (
        "Location",
        "Admin Level",
        "P-Code",
        "Legacy P-Code",
        "Name",
        "Parent P-Code",
    )
    rows = [dict(zip(headers, row)) for row in rows]
    pipeline = Pipeline.__new__(Pipeline)
    pipeline._configuration = load_yaml(
        join(
            "src",
            "hdx",
            "scraper",
            "operationalpresence",
            "config",
            "project_configuration.yaml",
        )
    )
    pipeline._error_handler = MockErrorHandler()
    pipeline._admins = []
    for admin_level in (1, 2):
        admin = AdminLevel(admin_level=admin_level)
        admin.setup_from_iterable(rows)
        pipeline._admins.append(admin)
    return pipeline


@pytest.mark.parametrize(
    "countryiso3,codes,names,expected",
    [
        # Source p-codes are for Niassa and Cidade de Lichinga in the global p-codes
        (
            "MOZ",
            ("MZ01", "MZ0101"),
            ("Cabo Delgado", "Ancuabe"),
            ["MOZ.002", "MOZ.002.002"],
        ),
        # The current Cidade de Lichinga is 12 times larger
        (
            "MOZ",
            ("MZ08", "MZ0802"),
            ("Niassa", "Cidade de Lichinga"),
            ["MOZ.001", ""],
        ),
        # Source p-codes are used for other countries
        ("AFG", ("AF01", "AF0101"), ("", ""), ["AFG.001", "AFG.001.001"]),
    ],
)
def test_matching_exceptions(pipeline, countryiso3, codes, names, expected):
    row = {
        "code1": codes[0],
        "code2": codes[1],
        "name1": names[0],
        "name2": names[1],
        "Warning": [],
    }
    _, adm_codes, _, adm_level = pipeline.get_adm_info(
        countryiso3, row, ["code1", "code2"], ["name1", "name2"], "dataset"
    )
    assert adm_codes == expected
    assert adm_level == 2
    assert row["Warning"] == []


def test_no_admin2_pcode_admin2s(pipeline):
    # Source p-code is that of Heliwa
    row = {"code1": "SO22", "code2": "SO2208", "name2": "Hodan", "Warning": []}
    provider_adm_names, adm_codes, adm_names, adm_level = pipeline.get_adm_info(
        "SOM", row, ["code1", "code2"], ["", "name2"], "dataset"
    )
    assert provider_adm_names == ["", "Hodan"]
    assert adm_codes == ["SOM.012", ""]
    assert adm_names == ["Banadir", ""]
    assert adm_level == 2
