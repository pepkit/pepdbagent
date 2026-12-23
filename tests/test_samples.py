from concurrent.futures import ThreadPoolExecutor

import peprs
import pytest

from pepdbagent.exceptions import SampleNotFoundError

from .utils import PEPDBAgentContextManager


@pytest.mark.skipif(
    not PEPDBAgentContextManager().db_setup(),
    reason="DB is not setup",
)
class TestSamples:
    @pytest.mark.parametrize(
        "namespace, name, sample_name",
        [
            ["namespace1", "amendments1", "pig_0h"],
        ],
    )
    def test_retrieve_one_sample(self, namespace, name, sample_name):
        with PEPDBAgentContextManager(add_data=True) as agent:
            one_sample = agent.sample.get(namespace, name, sample_name, raw=False)
            assert isinstance(one_sample, peprs.Sample)
            assert one_sample.sample_name == sample_name

    @pytest.mark.parametrize(
        "namespace, name, sample_name",
        [
            ["namespace1", "amendments1", "pig_0h"],
        ],
    )
    def test_retrieve_raw_sample(self, namespace, name, sample_name):
        with PEPDBAgentContextManager(add_data=True) as agent:
            one_sample = agent.sample.get(namespace, name, sample_name)
            assert isinstance(one_sample, dict)
            assert one_sample["sample_name"] == sample_name

    @pytest.mark.parametrize(
        "namespace, name, sample_name",
        [
            ["namespace2", "custom_index", "frog_1"],
        ],
    )
    def test_retrieve_sample_with_modified_sample_id(
        self, namespace, name, sample_name
    ):
        with PEPDBAgentContextManager(add_data=True) as agent:
            one_sample = agent.sample.get(namespace, name, sample_name, raw=False)
            assert isinstance(one_sample, peprs.Sample)
            assert one_sample.sample_id == "frog_1"

    @pytest.mark.parametrize(
        "namespace, name, sample_name",
        [
            ["namespace1", "amendments1", "pig_0h"],
        ],
    )
    def test_update(self, namespace, name, sample_name):
        with PEPDBAgentContextManager(add_data=True) as agent:
            agent.sample.update(
                namespace=namespace,
                name=name,
                tag="default",
                sample_name=sample_name,
                update_dict={"organism": "butterfly"},
            )
            one_sample = agent.sample.get(namespace, name, sample_name, raw=False)
            assert one_sample.organism == "butterfly"

    @pytest.mark.parametrize(
        "namespace, name, sample_name",
        [
            ["namespace1", "amendments1", "pig_0h"],
        ],
    )
    def test_update_sample_name(self, namespace, name, sample_name):
        with PEPDBAgentContextManager(add_data=True) as agent:
            agent.sample.update(
                namespace=namespace,
                name=name,
                tag="default",
                sample_name=sample_name,
                update_dict={"sample_name": "butterfly"},
            )
            one_sample = agent.sample.get(namespace, name, "butterfly", raw=False)
            assert one_sample.sample_name == "butterfly"

    @pytest.mark.parametrize(
        "namespace, name, sample_name",
        [
            ["namespace2", "custom_index", "frog_1"],
        ],
    )
    def test_update_custom_sample_id(self, namespace, name, sample_name):
        with PEPDBAgentContextManager(add_data=True) as agent:
            agent.sample.update(
                namespace=namespace,
                name=name,
                tag="default",
                sample_name=sample_name,
                update_dict={"sample_id": "butterfly"},
            )
            one_sample = agent.sample.get(namespace, name, "butterfly", raw=False)
            assert one_sample.sample_id == "butterfly"

    @pytest.mark.parametrize(
        "namespace, name, sample_name",
        [
            ["namespace1", "amendments1", "pig_0h"],
        ],
    )
    def test_add_new_attributes(self, namespace, name, sample_name):
        with PEPDBAgentContextManager(add_data=True) as agent:
            agent.sample.update(
                namespace=namespace,
                name=name,
                tag="default",
                sample_name=sample_name,
                update_dict={"new_attr": "butterfly"},
            )
            prj = agent.project.get(namespace, name, raw=False)

            assert prj.get_sample(sample_name).new_attr == "butterfly"

    @pytest.mark.parametrize(
        "namespace, name, sample_name",
        [
            ["namespace1", "amendments1", "pig_0h"],
        ],
    )
    def test_project_timestamp_was_changed(self, namespace, name, sample_name):
        with PEPDBAgentContextManager(add_data=True) as agent:
            annotation1 = agent.annotation.get(namespace, name, "default")
            import time

            time.sleep(0.2)
            agent.sample.update(
                namespace=namespace,
                name=name,
                tag="default",
                sample_name=sample_name,
                update_dict={"new_attr": "butterfly"},
            )
            annotation2 = agent.annotation.get(namespace, name, "default")

            assert (
                annotation1.results[0].last_update_date
                != annotation2.results[0].last_update_date
            )

    @pytest.mark.parametrize(
        "namespace, name, sample_name",
        [
            ["namespace1", "amendments1", "pig_0h"],
        ],
    )
    def test_delete_sample(self, namespace, name, sample_name):
        with PEPDBAgentContextManager(add_data=True) as agent:
            one_sample = agent.sample.get(namespace, name, sample_name, raw=False)
            assert isinstance(one_sample, peprs.Sample)

            agent.sample.delete(namespace, name, tag="default", sample_name=sample_name)

            with pytest.raises(SampleNotFoundError):
                agent.sample.get(
                    namespace, name, tag="default", sample_name=sample_name, raw=False
                )

    @pytest.mark.parametrize(
        "namespace, name, tag, sample_dict",
        [
            [
                "namespace1",
                "amendments1",
                "default",
                {
                    "sample_name": "new_sample",
                    "time": "new_time",
                },
            ],
        ],
    )
    def test_add_sample(self, namespace, name, tag, sample_dict):
        with PEPDBAgentContextManager(add_data=True) as agent:
            prj = agent.project.get(namespace, name, raw=False)
            agent.sample.add(namespace, name, tag, sample_dict)

            prj2 = agent.project.get(namespace, name, raw=False)

            assert len(prj.samples) + 1 == len(prj2.samples)
            assert prj2.samples[-1].sample_name == sample_dict["sample_name"]

    @pytest.mark.parametrize(
        "namespace, name, tag, sample_dict",
        [
            [
                "namespace1",
                "amendments1",
                "default",
                {
                    "sample_name": "pig_0h",
                    "time": "new_time",
                },
            ],
        ],
    )
    def test_overwrite_sample(self, namespace, name, tag, sample_dict):
        with PEPDBAgentContextManager(add_data=True) as agent:
            # peprs/polars infers numeric values from the sample table, so the
            # original time is loaded as int (not string).
            assert (
                agent.project.get(namespace, name, raw=False).get_sample("pig_0h").time
                == 0
            )
            agent.sample.add(namespace, name, tag, sample_dict, overwrite=True)

            assert (
                agent.project.get(namespace, name, raw=False).get_sample("pig_0h").time
                == "new_time"
            )

    @pytest.mark.parametrize(
        "namespace, name, tag, sample_dict",
        [
            [
                "namespace1",
                "amendments1",
                "default",
                {
                    "sample_name": "new_sample",
                    "time": "new_time",
                },
            ],
        ],
    )
    def test_delete_and_add(self, namespace, name, tag, sample_dict):
        with PEPDBAgentContextManager(add_data=True) as agent:
            prj = agent.project.get(namespace, name, raw=False)
            sample_dict = agent.sample.get(namespace, name, "pig_0h", raw=True)
            agent.sample.delete(namespace, name, tag, "pig_0h")
            agent.sample.add(namespace, name, tag, sample_dict)
            prj2 = agent.project.get(namespace, name, raw=False)
            assert (
                prj.get_sample("pig_0h").to_dict()
                == prj2.get_sample("pig_0h").to_dict()
            )

    def test_simultaneous_writes_keep_everything(self):
        project = dict(namespace="namespace1", name="amendments1", tag="default")
        with PEPDBAgentContextManager(add_data=True) as agent:
            before = len(agent.project.get(**project, raw=True)["samples"])

            def add(i):
                agent.sample.add(**project, sample_dict={"sample_name": f"new{i}"})

            def update(i):
                agent.sample.update(
                    **project, sample_name="pig_0h", update_dict={f"result{i}": i}
                )

            # More writers than the 15 connections in the pool
            with ThreadPoolExecutor(20) as pool:
                list(pool.map(add, range(20)))
                list(pool.map(update, range(20)))

            samples = agent.project.get(**project, raw=True)["samples"]
            assert len(samples) == before + 20
            updated = agent.sample.get(**project, sample_name="pig_0h")
            assert {f"result{i}" for i in range(20)} <= updated.keys()

    def test_sample_can_be_added_to_an_emptied_project(self):
        """Deleting every sample must not make the project unreadable or unwritable."""
        project = dict(namespace="namespace1", name="amendments1", tag="default")
        with PEPDBAgentContextManager(add_data=True) as agent:
            for sample in agent.project.get(**project, raw=True)["samples"]:
                agent.sample.delete(**project, sample_name=sample["sample_name"])

            assert agent.project.get(**project, raw=True)["samples"] == []

            agent.sample.add(**project, sample_dict={"sample_name": "first_again"})
            samples = agent.project.get(**project, raw=True)["samples"]
            assert [sample["sample_name"] for sample in samples] == ["first_again"]
