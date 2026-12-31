import logging
from datetime import datetime

from hdx.api.configuration import Configuration
from hdx.location.adminlevel import AdminLevel
from hdx.utilities.dateparse import parse_date_range
from hdx.utilities.dictandlist import dict_of_dicts_add
from hdx.utilities.retriever import Retrieve
from hdx.utilities.text import number_format

logger = logging.getLogger(__name__)


class Pipeline:
    headers = (
        "MPI",
        "Headcount Ratio",
        "Intensity of Deprivation",
        "Vulnerable to Poverty",
        "In Severe Poverty",
    )
    timepoints = ("t0", "t1")

    def __init__(
        self,
        configuration: Configuration,
        retriever: Retrieve,
        adminone: AdminLevel,
    ) -> None:
        self._configuration = configuration
        self._retriever = retriever
        self._adminone = adminone
        self._standardised_global = {}
        self._standardised_global_trend = [{}, {}]
        self._standardised_countries = {}
        self._standardised_countries_trend = [{}, {}]
        self._date_ranges = {}

    def process_date(
        self, countryiso3: str, date_range: str, row: dict
    ) -> tuple[datetime, datetime]:
        date_range = date_range.split("-")
        if len(date_range) == 2:
            start_date, _ = parse_date_range(date_range[0])
            _, end_date = parse_date_range(date_range[1])
        else:
            start_date, end_date = parse_date_range(date_range[0], max_endtime=True)
        row["Start Date"] = start_date
        row["End Date"] = end_date

        def update_date_range(countryiso3: str):
            current_date_range = self._date_ranges.get(countryiso3)
            if current_date_range is None:
                self._date_ranges[countryiso3] = {
                    "start": start_date,
                    "end": end_date,
                }
            else:
                current_date_range["start"] = min(
                    current_date_range["start"], start_date
                )
                current_date_range["end"] = max(current_date_range["end"], end_date)

        update_date_range(countryiso3)
        update_date_range("global")
        return start_date, end_date

    def get_admin1_code(self, countryiso3: str, admin1_name: str) -> str | None:
        if countryiso3 in self._configuration["no_pcode_countries"]:
            return None
        admin1_code, _ = self._adminone.get_pcode(countryiso3, admin1_name)
        if admin1_code in self._configuration["changed_pcodes"].get(countryiso3, []):
            return None
        return admin1_code

    def add_row(
        self,
        countryiso3: str,
        admin1_code: str,
        admin1_name: str,
        date_range: str,
        row: dict,
        global_dict: dict,
        country_dict: dict,
        msg: str,
    ) -> None:
        start_date, end_date = self.process_date(countryiso3, date_range, row)
        key = (
            countryiso3,
            admin1_code or "",
            admin1_name or "",
            start_date,
            end_date,
        )
        if key in global_dict:
            logger.error(f"Key {key} already exists in {msg}!")
            return
        global_dict[key] = row
        dict_of_dicts_add(country_dict, countryiso3, key, row)

    @classmethod
    def set_mpi(cls, inheaders: tuple[str], inrow: dict, row: dict) -> None:
        for i, inheader in enumerate(inheaders):
            header = cls.headers[i]
            decimals = 3 if header == "MPI" else 2
            row[header] = number_format(inrow[inheader], format=f"%.{decimals}f")

    def read_mpi_national_data(
        self, path: str, format: str, sheet: str, headers: list[str]
    ) -> None:
        inheaders = (
            "Multidimensional poverty Multidimensional Poverty Index (MPI = H*A) Range 0 to 1",
            "Multidimensional poverty Headcount ratio: Population in multidimensional poverty (H) % Population",
            "Multidimensional poverty Intensity of deprivation among the poor (A) Average % of weighted deprivations",
            "Multidimensional poverty Vulnerable to poverty (who experience 20-33.32% of deprivation) % Population",
            "Multidimensional poverty In severe poverty (who experience 50% or more deprivations) % Population",
        )
        _, iterator = self._retriever.downloader.get_tabular_rows(
            path,
            format=format,
            sheet=sheet,
            headers=headers,
            dict_form=True,
        )
        for inrow in iterator:
            countryiso3 = inrow["ISO country code"]
            if not countryiso3:
                continue
            row = {
                "Country ISO3": countryiso3,
                "Admin 1 PCode": "",
                "Admin 1 Name": "",
                "Survey": inrow["MPI data source Survey"],
            }
            self.set_mpi(inheaders, inrow, row)
            date_range = inrow["MPI data source Year"]
            self.add_row(
                countryiso3,
                "",
                "",
                date_range,
                row,
                self._standardised_global,
                self._standardised_countries,
                "mpi_national",
            )

    def read_mpi_subnational_data(
        self, path: str, format: str, sheet: str, headers: list[str]
    ) -> None:
        inheaders = (
            "Multidimensional poverty by region Multidimensional Poverty Index (MPI = H*A) Range 0 to 1",
            "Multidimensional poverty by region Headcount ratio: Population in multidimensional poverty (H) % Population",
            "Multidimensional poverty by region Intensity of deprivation among the poor (A) Average % of weighted deprivations",
            "Multidimensional poverty by region Vulnerable to poverty (who experience 20-33.32% of deprivation) % Population",
            "Multidimensional poverty by region In severe poverty (who experience 50% or more deprivations) % Population",
        )
        _, iterator = self._retriever.downloader.get_tabular_rows(
            path,
            format=format,
            sheet=sheet,
            headers=headers,
            dict_form=True,
        )
        for inrow in iterator:
            countryiso3 = inrow["ISO country code"]
            if not countryiso3:
                continue
            admin1_name = inrow.get("Subnational  region")
            admin1_code = self.get_admin1_code(countryiso3, admin1_name)
            row = {
                "Country ISO3": countryiso3,
                "Admin 1 PCode": admin1_code,
                "Admin 1 Name": admin1_name,
                "Survey": inrow["MPI data source Survey"],
            }
            self.set_mpi(inheaders, inrow, row)
            date_range = inrow["MPI data source Year"]
            self.add_row(
                countryiso3,
                admin1_code,
                admin1_name,
                date_range,
                row,
                self._standardised_global,
                self._standardised_countries,
                "mpi_subnational",
            )

    def read_trends_national_data(
        self, path: str, format: str, sheet: str, headers: list[str]
    ) -> None:
        inheaders_tn = []
        for timepoint in self.timepoints:
            inheaders = (
                f"Multidimensional Poverty Index (MPIT) {timepoint} Range  0 to 1",
                f"Multidimensional Headcount Ratio (HT) {timepoint} % pop.",
                f"Intensity of Poverty (AT) {timepoint} Avg % of  weighted deprivations",
                f"Vulnerable to poverty {timepoint} % pop.",
                f"In severe poverty {timepoint} % pop.",
            )
            inheaders_tn.append(inheaders)
        _, iterator = self._retriever.downloader.get_tabular_rows(
            path,
            format=format,
            sheet=sheet,
            headers=headers,
            dict_form=True,
        )
        for inrow in iterator:
            countryiso3 = inrow["ISO country code"]
            if not countryiso3:
                continue
            for i, timepoint in enumerate(self.timepoints):
                row = {
                    "Country ISO3": countryiso3,
                    "Admin 1 PCode": "",
                    "Admin 1 Name": "",
                    "Survey": inrow[f"MPI data source {timepoint} Survey"],
                }
                inheaders = inheaders_tn[i]
                self.set_mpi(inheaders, inrow, row)
                date_range = inrow[f"MPI data source {timepoint} Year"]
                self.add_row(
                    countryiso3,
                    "",
                    "",
                    date_range,
                    row,
                    self._standardised_global_trend[i],
                    self._standardised_countries_trend[i],
                    "trends_national",
                )

    def read_trends_subnational_data(
        self, path: str, format: str, sheet: str, headers: list[str]
    ) -> None:
        inheaders_tn = []
        for timepoint in self.timepoints:
            inheaders = (
                f"Multidimensional Poverty Index (MPIT) {timepoint} Range 0 to 1",
                f"Multidimensional Headcount Ratio (HT) {timepoint} % pop.",
                f"Intensity of Poverty (AT) {timepoint} Avg % of  weighted deprivations",
                f"Vulnerable to poverty {timepoint} % pop.",
                f"In severe poverty {timepoint} % pop.",
            )
            inheaders_tn.append(inheaders)
        _, iterator = self._retriever.downloader.get_tabular_rows(
            path,
            format=format,
            sheet=sheet,
            headers=headers,
            dict_form=True,
        )
        for inrow in iterator:
            countryiso3 = inrow["ISO country code"]
            if not countryiso3:
                continue
            admin1_name = inrow["Region"]
            admin1_code = self.get_admin1_code(countryiso3, admin1_name)
            for i, timepoint in enumerate(self.timepoints):
                row = {
                    "Country ISO3": countryiso3,
                    "Admin 1 PCode": admin1_code,
                    "Admin 1 Name": admin1_name,
                    "Survey": inrow[f"MPI data source {timepoint} Survey"],
                }
                inheaders = inheaders_tn[i]
                self.set_mpi(inheaders, inrow, row)
                date_range = inrow[f"MPI data source {timepoint} Year"]
                self.add_row(
                    countryiso3,
                    admin1_code,
                    admin1_name,
                    date_range,
                    row,
                    self._standardised_global_trend[i],
                    self._standardised_countries_trend[i],
                    "trends_subnational",
                )

    def process(self) -> tuple[str, str, str]:
        datasetinfo = self._configuration["datasetinfo"]
        format = datasetinfo["format"]
        headers = datasetinfo["headers"]

        mpi_and_partial_indices = datasetinfo["mpi_and_partial_indices"]
        mpi_national = mpi_and_partial_indices["national"]
        url = mpi_national["url"]
        mpi_national_path = self._retriever.download_file(
            url, "national-results-mpi.xlsx"
        )
        sheet = mpi_national["sheet"]
        self.read_mpi_national_data(mpi_national_path, format, sheet, headers)

        mpi_subnational = mpi_and_partial_indices["subnational"]
        url = mpi_subnational["url"]
        mpi_subnational_path = self._retriever.download_file(
            url, "subnational-results-mpi.xlsx"
        )
        sheet = mpi_subnational["sheet"]
        self.read_mpi_subnational_data(mpi_subnational_path, format, sheet, headers)

        trend_over_time = datasetinfo["trend_over_time"]
        url = trend_over_time["url"]
        trend_path = self._retriever.download_file(url, "trends-over-time-mpi.xlsx")
        sheet = trend_over_time["national_sheet"]
        self.read_trends_national_data(trend_path, format, sheet, headers)
        sheet = trend_over_time["subnational_sheet"]
        self.read_trends_subnational_data(trend_path, format, sheet, headers)

        return mpi_national_path, mpi_subnational_path, trend_path

    def get_standardised_global(self) -> dict:
        return self._standardised_global

    def get_standardised_countries(self) -> dict:
        return self._standardised_countries

    def get_standardised_global_trend(self) -> dict:
        self._standardised_global_trend[0].update(self._standardised_global_trend[1])
        return self._standardised_global_trend[0]

    def get_standardised_countries_trend(self) -> dict:
        for key, value in self._standardised_countries_trend[0].items():
            value.update(self._standardised_countries_trend[1][key])
        return self._standardised_countries_trend[0]

    def get_date_ranges(self) -> dict:
        return self._date_ranges
