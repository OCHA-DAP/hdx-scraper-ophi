import logging
from collections.abc import Iterable
from typing import ClassVar

from hdx.api.configuration import Configuration
from hdx.data.dataset import Dataset
from hdx.data.resource import Resource
from hdx.data.showcase import Showcase
from hdx.utilities.retriever import Retrieve
from slugify import slugify

logger = logging.getLogger(__name__)


class DatasetGenerator:
    tags: ClassVar[list[str]] = [
        "development",
        "education",
        "health",
        "indicators",
        "mortality",
        "nutrition",
        "poverty",
        "socioeconomics",
        "sustainable development goals-sdg",
        "water sanitation and hygiene-wash",
    ]

    def __init__(
        self,
        configuration: Configuration,
        mpi_national_path: str,
        mpi_subnational_path: str,
        trend_path: str,
    ) -> None:
        self._configuration = configuration
        self._showcase_links = {}
        self._mpi_national_path = mpi_national_path
        self._mpi_subnational_path = mpi_subnational_path
        self._trend_path = trend_path
        self._headers = configuration["headers"]
        self._data_dictionary = configuration["data_dictionary"]

    def load_showcase_links(self, retriever: Retrieve) -> None:
        url = self._configuration["showcaseinfo"]["urls"]
        _, iterator = retriever.get_tabular_rows(url, dict_form=True, format="csv")
        for row in iterator:
            self._showcase_links[row["Country code"]] = row["URL"]

    def generate_resource(
        self,
        dataset: Dataset,
        resource_name: str,
        resource_description: str,
        rows: Iterable,
        folder: str,
        filename: str,
        p_coded: bool | None = None,
    ) -> bool:
        resourcedata = {
            "name": resource_name,
            "description": resource_description,
        }
        if p_coded:
            resourcedata["p_coded"] = p_coded

        success, _results = dataset.generate_resource(
            folder,
            filename,
            rows,
            resourcedata,
            self._headers,
        )
        return success

    def _slugified_name(self, name: str) -> str:
        return slugify(name).lower()

    def generate_dataset_metadata(
        self,
        title: str,
        name: str,
    ) -> Dataset | None:
        logger.info(f"Creating dataset: {title}")
        dataset = Dataset(
            {
                "name": self._slugified_name(name),
                "title": title,
            }
        )
        dataset.set_maintainer("196196be-6037-4488-8b71-d786adf4c081")
        dataset.set_organization("00547685-9ded-4d69-9ca5-47d5278ead7c")
        dataset.add_tags(self.tags)
        dataset.set_subnational(True)
        return dataset

    @staticmethod
    def get_title(countryname: str) -> str:
        if countryname == "Global":
            return "Global Multidimensional Poverty Index (Global MPI)"
        return f"{countryname} Global Multidimensional Poverty Index (Global MPI)"

    @staticmethod
    def get_name(countryiso3: str) -> str:
        return f"{countryiso3} MPI"

    def generate_showcase(
        self,
        countryiso3: str,
        countryname: str,
    ) -> Showcase | None:
        url = self._showcase_links.get(countryiso3)
        if not url:
            return None
        name = self.get_name(countryiso3)
        title = self.get_title(countryname)
        showcase = Showcase(
            {
                "name": f"{self._slugified_name(name)}-showcase",
                "title": title,
                "notes": self._configuration["showcaseinfo"]["notes"],
                "url": self._showcase_links[countryiso3],
                "image_url": "https://raw.githubusercontent.com/OCHA-DAP/hdx-scraper-ophi/main/ophi_mpi.jpg",
            }
        )
        showcase.add_tags(self.tags)
        return showcase

    def generate_dataset(
        self,
        folder: str,
        standardised_rows: dict,
        standardised_trend_rows: dict,
        countryiso3: str,
        countryname: str,
        date_range: dict,
    ) -> Dataset | None:
        if not standardised_rows and not standardised_trend_rows:
            return None
        title = self.get_title(countryname)
        name = self.get_name(countryiso3)
        prefix = "Global" if countryname == "Global" else f"{countryname} Global"
        dataset = self.generate_dataset_metadata(title, name)
        dataset.set_time_period(date_range["start"], date_range["end"])
        resource_descriptions = self._configuration["resource_descriptions"]
        # Only files with at least one p-code are p-coded
        mpi_p_coded, trends_p_coded = (
            any(row["Admin 1 PCode"] for row in rows.values())
            for rows in (standardised_rows, standardised_trend_rows)
        )

        if standardised_rows:
            resource_name = f"{prefix} MPI and Partial Indices"
            filename = f"{countryiso3}_mpi.csv"
            success = self.generate_resource(
                dataset,
                resource_name,
                resource_descriptions["standardised_mpi"],
                (standardised_rows[key] for key in sorted(standardised_rows)),
                folder,
                filename,
                p_coded=mpi_p_coded,
            )
            if success is False:
                logger.warning(f"{name} has no data!")
                return None

        resource_name = f"{prefix} MPI Trends Over Time"
        filename = f"{countryiso3}_mpi_trends.csv"
        success = self.generate_resource(
            dataset,
            resource_name,
            resource_descriptions["standardised_trends"],
            (standardised_trend_rows[key] for key in sorted(standardised_trend_rows)),
            folder,
            filename,
            p_coded=trends_p_coded,
        )
        return dataset

    def generate_global_dataset(
        self,
        folder: str,
        standardised_rows: dict,
        standardised_trend_rows: dict,
        date_range: dict,
    ) -> Dataset | None:
        if not standardised_rows:
            return None
        dataset = self.generate_dataset(
            folder,
            standardised_rows,
            standardised_trend_rows,
            "global",
            "Global",
            date_range,
        )
        for resource in dataset.get_resources():
            resource.set_hdx_data_dictionary(self._data_dictionary)
        dataset.set_expected_update_frequency("As needed")

        resource_descriptions = self._configuration["resource_descriptions"]
        resourcedata = {
            "name": "MPI and Partial Indices National Database",
            "description": resource_descriptions["mpi_national"],
        }
        resource = Resource(resourcedata)
        resource.set_format("xlsx")
        resource.set_file_to_upload(self._mpi_national_path)
        dataset.add_update_resource(resource)

        resourcedata = {
            "name": "MPI and Partial Indices Subnational Database",
            "description": resource_descriptions["mpi_subnational"],
        }
        resource = Resource(resourcedata)
        resource.set_format("xlsx")
        resource.set_file_to_upload(self._mpi_subnational_path)
        dataset.add_update_resource(resource)

        resourcedata = {
            "name": "Trends Over Time MPI Database",
            "description": resource_descriptions["trends"],
        }
        resource = Resource(resourcedata)
        resource.set_format("xlsx")
        resource.set_file_to_upload(self._trend_path)
        dataset.add_update_resource(resource)

        return dataset
