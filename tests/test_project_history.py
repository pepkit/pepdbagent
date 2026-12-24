import copy

import peprs
import pytest
from sqlalchemy import and_, select
from sqlalchemy.orm import Session

from pepdbagent.const import MAX_HISTORY_SAMPLES_NUMBER, PEPHUB_SAMPLE_ID_KEY
from pepdbagent.db_utils import (
    HistoryProjects,
    HistorySamples,
    Projects,
    UpdateTypes,
)
from pepdbagent.exceptions import HistoryBrokenError, HistoryNotFoundError

from .utils import PEPDBAgentContextManager

TARGET = {"namespace": "namespace1", "name": "amendments1", "tag": "default"}
NEW_SAMPLE = {
    "sample_name": "new_sample",
    "protocol": "new_protocol",
    PEPHUB_SAMPLE_ID_KEY: None,
}


def _edit(sample: dict, value: str = "changed") -> None:
    """Change one sample in place."""
    sample["protocol"] = value


def _save_table(agent, change) -> int:
    """Save the whole sample table with a change applied, and return the history id."""
    prj = agent.project.get(**TARGET, with_id=True)
    change(prj["samples"])
    agent.project.update(
        **TARGET, update_dict={"project": peprs.Project.from_dict(prj)}
    )
    return agent.project.get_history(**TARGET).history[0].change_id


def _old_samples(agent, history_id: int) -> list[dict]:
    """Samples of the project as of a history entry."""
    return agent.project.get_project_from_history(
        **TARGET, history_id=history_id, raw=True, with_id=True
    )["samples"]


def _write_old_history_entry(
    agent,
    guid: str,
    parent_guid: str | None,
    sample_json: dict,
    change_type: UpdateTypes,
) -> int:
    """Write a history entry by hand, the way a version before 0.13.2 would have."""
    with Session(agent.pep_db_engine.engine) as session:
        project_id = session.scalar(
            select(Projects.id).where(
                and_(
                    Projects.namespace == TARGET["namespace"],
                    Projects.name == TARGET["name"],
                    Projects.tag == TARGET["tag"],
                )
            )
        )
        entry = HistoryProjects(
            project_id=project_id,
            user=TARGET["namespace"],
            project_yaml=agent.project.get_config(**TARGET),
            sample_changes_mapping=[
                HistorySamples(
                    guid=guid,
                    parent_guid=parent_guid,
                    sample_json=sample_json,
                    change_type=change_type,
                )
            ],
        )
        session.add(entry)
        session.commit()
        return entry.id


@pytest.mark.skipif(
    not PEPDBAgentContextManager().db_setup(),
    reason="DB is not setup",
)
class TestProjectHistory:
    """
    Test project methods
    """

    @pytest.mark.parametrize(
        "namespace, name, sample_name",
        [
            ["namespace1", "amendments1", "pig_0h"],
        ],
    )
    def test_get_add_history_all_annotation(self, namespace, name, sample_name):
        with PEPDBAgentContextManager(add_data=True) as agent:
            prj = agent.project.get(namespace, name, tag="default", with_id=True)

            prj["samples"][0]["sample_name"] = "new_sample_name"

            del prj["samples"][1]
            del prj["samples"][2]
            new_sample1 = {
                "sample_name": "new_sample",
                "protocol": "new_protocol",
                PEPHUB_SAMPLE_ID_KEY: None,
            }
            new_sample2 = {
                "sample_name": "new_sample2",
                "protocol": "new_protocol2",
                PEPHUB_SAMPLE_ID_KEY: None,
            }

            prj["samples"].append(new_sample1.copy())
            prj["samples"].append(new_sample2.copy())

            agent.project.update(
                namespace=namespace,
                name=name,
                tag="default",
                update_dict={"project": peprs.Project.from_dict(prj)},
            )

            project_history = agent.project.get_history(namespace, name, tag="default")

            assert len(project_history.history) == 1

    @pytest.mark.parametrize(
        "namespace, name, sample_name",
        [
            ["namespace1", "amendments1", "pig_0h"],
        ],
    )
    def test_get_add_history_all_project(self, namespace, name, sample_name):
        with PEPDBAgentContextManager(add_data=True) as agent:
            prj_init = agent.project.get(namespace, name, tag="default", raw=False)
            prj = agent.project.get(namespace, name, tag="default", with_id=True)

            # prj["samples"][0]["sample_name"] = "new_sample_name"

            del prj["samples"][1]
            del prj["samples"][2]
            new_sample1 = {
                "sample_name": "new_sample",
                "protocol": "new_protocol",
                PEPHUB_SAMPLE_ID_KEY: None,
            }
            new_sample2 = {
                "sample_name": "new_sample2",
                "protocol": "new_protocol2",
                PEPHUB_SAMPLE_ID_KEY: None,
            }

            prj["samples"].append(new_sample1.copy())
            prj["samples"].append(new_sample2.copy())

            agent.project.update(
                namespace=namespace,
                name=name,
                tag="default",
                update_dict={"project": peprs.Project.from_dict(prj)},
            )

            history_prj = agent.project.get_project_from_history(
                namespace, name, tag="default", history_id=1, raw=False
            )
            assert prj_init == history_prj

    @pytest.mark.parametrize(
        "namespace, name, sample_name",
        [
            ["namespace1", "amendments1", "pig_0h"],
        ],
    )
    def test_get_history_multiple_changes(self, namespace, name, sample_name):
        with PEPDBAgentContextManager(add_data=True) as agent:
            prj = agent.project.get(namespace, name, tag="default", with_id=True)

            del prj["samples"][1]

            agent.project.update(
                namespace=namespace,
                name=name,
                tag="default",
                update_dict={"project": peprs.Project.from_dict(prj)},
            )

            prj = agent.project.get(namespace, name, tag="default", with_id=True)

            new_sample1 = {
                "sample_name": "new_sample",
                "protocol": "new_protocol",
                PEPHUB_SAMPLE_ID_KEY: None,
            }
            prj["samples"].append(new_sample1.copy())

            agent.project.update(
                namespace=namespace,
                name=name,
                tag="default",
                update_dict={"project": peprs.Project.from_dict(prj)},
            )

            history = agent.project.get_history(namespace, name, tag="default")

            assert len(history.history) == 2

    @pytest.mark.parametrize(
        "namespace, name, sample_name",
        [
            ["namespace1", "amendments1", "pig_0h"],
        ],
    )
    def test_get_project_incorrect_history_id(self, namespace, name, sample_name):
        with PEPDBAgentContextManager(add_data=True) as agent:
            prj = agent.project.get(namespace, name, tag="default", with_id=True)
            del prj["samples"][1]

            agent.project.update(
                namespace=namespace,
                name=name,
                tag="default",
                update_dict={"project": peprs.Project.from_dict(prj)},
            )

            with pytest.raises(HistoryNotFoundError):
                agent.project.get_project_from_history(
                    namespace, "amendments2", tag="default", history_id=1, raw=False
                )

    @pytest.mark.parametrize(
        "namespace, name, sample_name",
        [
            ["namespace1", "amendments1", "pig_0h"],
        ],
    )
    def test_get_history_none(self, namespace, name, sample_name):
        with PEPDBAgentContextManager(add_data=True) as agent:
            history_annot = agent.project.get_history(namespace, name, tag="default")
            assert len(history_annot.history) == 0

    @pytest.mark.parametrize(
        "namespace, name, sample_name",
        [
            ["namespace1", "amendments1", "pig_0h"],
        ],
    )
    def test_delete_all_history(self, namespace, name, sample_name):
        with PEPDBAgentContextManager(add_data=True) as agent:
            prj = agent.project.get(namespace, name, tag="default", with_id=True)

            del prj["samples"][1]

            agent.project.update(
                namespace=namespace,
                name=name,
                tag="default",
                update_dict={"project": peprs.Project.from_dict(prj)},
            )

            prj = agent.project.get(namespace, name, tag="default", with_id=True)

            new_sample1 = {
                "sample_name": "new_sample",
                "protocol": "new_protocol",
                PEPHUB_SAMPLE_ID_KEY: None,
            }
            prj["samples"].append(new_sample1.copy())

            agent.project.update(
                namespace=namespace,
                name=name,
                tag="default",
                update_dict={"project": peprs.Project.from_dict(prj)},
            )

            history = agent.project.get_history(namespace, name, tag="default")

            assert len(history.history) == 2

            agent.project.delete_history(
                namespace, name, tag="default", history_id=None
            )

            history = agent.project.get_history(namespace, name, tag="default")
            assert len(history.history) == 0

            project_exists = agent.project.exists(namespace, name, tag="default")
            assert project_exists

    @pytest.mark.parametrize(
        "namespace, name, sample_name",
        [
            ["namespace1", "amendments1", "pig_0h"],
        ],
    )
    def test_delete_one_history(self, namespace, name, sample_name):
        with PEPDBAgentContextManager(add_data=True) as agent:
            prj = agent.project.get(namespace, name, tag="default", with_id=True)

            del prj["samples"][1]

            agent.project.update(
                namespace=namespace,
                name=name,
                tag="default",
                update_dict={"project": peprs.Project.from_dict(prj)},
            )

            prj = agent.project.get(namespace, name, tag="default", with_id=True)

            new_sample1 = {
                "sample_name": "new_sample",
                "protocol": "new_protocol",
                PEPHUB_SAMPLE_ID_KEY: None,
            }
            prj["samples"].append(new_sample1.copy())

            agent.project.update(
                namespace=namespace,
                name=name,
                tag="default",
                update_dict={"project": peprs.Project.from_dict(prj)},
            )

            history = agent.project.get_history(namespace, name, tag="default")

            assert len(history.history) == 2

            agent.project.delete_history(namespace, name, tag="default", history_id=1)

            history = agent.project.get_history(namespace, name, tag="default")

            assert len(history.history) == 1
            assert history.history[0].change_id == 2

    @pytest.mark.parametrize(
        "namespace, name, sample_name",
        [
            ["namespace1", "amendments1", "pig_0h"],
        ],
    )
    def test_restore_project(self, namespace, name, sample_name):
        with PEPDBAgentContextManager(add_data=True) as agent:
            prj_org = agent.project.get(namespace, name, tag="default", with_id=False)
            prj = agent.project.get(namespace, name, tag="default", with_id=True)

            del prj["samples"][1]

            agent.project.update(
                namespace=namespace,
                name=name,
                tag="default",
                update_dict={"project": peprs.Project.from_dict(prj)},
            )

            prj = agent.project.get(namespace, name, tag="default", with_id=True)

            new_sample1 = {
                "sample_name": "new_sample",
                "protocol": "new_protocol",
                PEPHUB_SAMPLE_ID_KEY: None,
            }
            prj["samples"].append(new_sample1.copy())

            agent.project.update(
                namespace=namespace,
                name=name,
                tag="default",
                update_dict={"project": peprs.Project.from_dict(prj)},
            )

            agent.project.restore(namespace, name, tag="default", history_id=1)

            restored_project = agent.project.get(
                namespace, name, tag="default", with_id=False
            )

            assert prj_org == restored_project

    @pytest.mark.parametrize("n_deleted, edited", [(1, 0), (2, None), (2, 0)])
    def test_older_version_survives_edit_plus_delete(self, n_deleted, edited):
        """The older version keeps every row, in order, and restoring it brings them back."""
        target = {"namespace": "namespace1", "name": "amendments1", "tag": "default"}
        with PEPDBAgentContextManager(add_data=True) as agent:
            before = agent.project.get(**target, with_id=True)["samples"]

            prj = agent.project.get(**target, with_id=True)
            del prj["samples"][:n_deleted]
            if edited is not None:
                prj["samples"][edited]["protocol"] = "changed"
            agent.project.update(
                **target, update_dict={"project": peprs.Project.from_dict(prj)}
            )

            history_id = agent.project.get_history(**target).history[0].change_id
            old = agent.project.get_project_from_history(
                **target, history_id=history_id, raw=True, with_id=True
            )
            assert old["samples"] == before

            agent.project.restore(**target, history_id=history_id)
            assert agent.project.get(**target, with_id=True)["samples"] == before

    @pytest.mark.parametrize("change", ["add", "update", "delete_first", "delete_last"])
    def test_single_sample_change_is_recorded(self, change):
        """Changing one sample through the sample API keeps the older version intact."""
        with PEPDBAgentContextManager(add_data=True) as agent:
            before = copy.deepcopy(agent.project.get(**TARGET, with_id=True)["samples"])
            history_id = _save_table(agent, lambda samples: _edit(samples[0]))

            if change == "add":
                agent.sample.add(
                    **TARGET, sample_dict={"sample_name": "added", "protocol": "RRBS"}
                )
            elif change == "update":
                agent.sample.update(
                    **TARGET,
                    sample_name=before[1]["sample_name"],
                    update_dict={"protocol": "changed"},
                )
            elif change == "delete_first":
                agent.sample.delete(**TARGET, sample_name=before[0]["sample_name"])
            else:
                agent.sample.delete(**TARGET, sample_name=before[-1]["sample_name"])

            assert _old_samples(agent, history_id) == before

            agent.project.restore(**TARGET, history_id=history_id)
            assert agent.project.get(**TARGET, with_id=True)["samples"] == before

    def test_overwrite_is_recorded(self):
        """Overwriting a project keeps the version from before the overwrite."""
        with PEPDBAgentContextManager(add_data=True) as agent:
            before = copy.deepcopy(agent.project.get(**TARGET, with_id=True)["samples"])
            history_id = _save_table(agent, lambda samples: _edit(samples[0]))

            prj = agent.project.get(**TARGET, with_id=True)
            for sample in prj["samples"]:
                del sample[PEPHUB_SAMPLE_ID_KEY]
            del prj["samples"][0]
            agent.project.create(
                **TARGET, project=peprs.Project.from_dict(prj), overwrite=True
            )

            assert _old_samples(agent, history_id) == before

    @pytest.mark.parametrize(
        "later_change", ["edit", "delete_edited", "delete_inserted"]
    )
    def test_deleting_later_history_entry_keeps_older_ones(self, later_change):
        """A later entry's changes are folded into the entry before it when it is deleted."""
        with PEPDBAgentContextManager(add_data=True) as agent:
            before = copy.deepcopy(agent.project.get(**TARGET, with_id=True)["samples"])

            if later_change == "delete_inserted":
                first = _save_table(
                    agent, lambda samples: samples.append(NEW_SAMPLE.copy())
                )
                second = _save_table(agent, lambda samples: samples.pop())
            else:
                first = _save_table(agent, lambda samples: _edit(samples[1]))
                if later_change == "edit":
                    second = _save_table(agent, lambda samples: _edit(samples[0], "x"))
                else:
                    second = _save_table(agent, lambda samples: samples.pop(1))

            agent.project.delete_history(**TARGET, history_id=second)

            assert _old_samples(agent, first) == before

            agent.project.restore(**TARGET, history_id=first)
            assert agent.project.get(**TARGET, with_id=True)["samples"] == before

    def test_history_of_project_over_sample_limit(self):
        """Projects over the sample limit get history, but a change over it drops history."""
        target = {"namespace": "namespace1", "name": "big", "tag": "default"}
        samples = [
            {"sample_name": f"sample{number}", "protocol": "RRBS"}
            for number in range(MAX_HISTORY_SAMPLES_NUMBER + 1)
        ]
        with PEPDBAgentContextManager(add_data=False) as agent:
            agent.project.create(
                **target,
                project=peprs.Project.from_dict(
                    {
                        "config": {"pep_version": "2.1.0", "name": "big"},
                        "samples": samples,
                        "subsamples": [],
                    }
                ),
            )
            before = agent.project.get(**target, with_id=True)["samples"]

            prj = agent.project.get(**target, with_id=True)
            prj["samples"][0]["protocol"] = "changed"
            agent.project.update(
                **target, update_dict={"project": peprs.Project.from_dict(prj)}
            )

            history = agent.project.get_history(**target).history
            assert len(history) == 1
            assert (
                agent.project.get_project_from_history(
                    **target, history_id=history[0].change_id, raw=True, with_id=True
                )["samples"]
                == before
            )

            # A change bigger than the limit is not recorded, so no older entry is left
            prj = agent.project.get(**target, with_id=True)
            for sample in prj["samples"]:
                sample["protocol"] = "all changed"
            agent.project.update(
                **target, update_dict={"project": peprs.Project.from_dict(prj)}
            )

            assert agent.project.get_history(**target).history == []

    @pytest.mark.parametrize(
        "namespace, name",
        [
            ["namespace1", "amendments1"],
        ],
    )
    def test_overwrite_without_history(self, namespace, name):
        """record_history=False keeps no copy, and leaves no unopenable entries."""
        with PEPDBAgentContextManager(add_data=True) as agent:
            prj = agent.project.get(namespace=namespace, name=name, tag="default")

            agent.project.create(
                project=prj,
                namespace=namespace,
                name=name,
                tag="default",
                overwrite=True,
            )
            assert (
                len(agent.project.get_history(namespace, name, "default").history) == 1
            )

            agent.project.create(
                project=prj,
                namespace=namespace,
                name=name,
                tag="default",
                overwrite=True,
                record_history=False,
            )
            assert agent.project.get_history(namespace, name, "default").history == []

    def test_broken_old_history_is_refused(self):
        """History from before 0.13.2 that lost a row's position is not replayed."""
        with PEPDBAgentContextManager(add_data=True) as agent:
            before = copy.deepcopy(agent.project.get(**TARGET, with_id=True)["samples"])
            history_id = _write_old_history_entry(
                agent,
                guid=before[1][PEPHUB_SAMPLE_ID_KEY],
                parent_guid=None,
                sample_json={
                    key: value
                    for key, value in before[1].items()
                    if key != PEPHUB_SAMPLE_ID_KEY
                },
                change_type=UpdateTypes.UPDATE,
            )

            with pytest.raises(HistoryBrokenError):
                _old_samples(agent, history_id)

            with pytest.raises(HistoryBrokenError):
                agent.project.restore(**TARGET, history_id=history_id)

            assert agent.project.get(**TARGET, with_id=True)["samples"] == before

    def test_record_of_a_sample_that_is_gone_is_ignored(self):
        """Versions before 0.13.2 left records of rows they deleted without recording."""
        with PEPDBAgentContextManager(add_data=True) as agent:
            before = copy.deepcopy(agent.project.get(**TARGET, with_id=True)["samples"])
            history_id = _write_old_history_entry(
                agent,
                guid="guid-of-a-row-that-is-gone",
                parent_guid=None,
                sample_json={"sample_name": "gone"},
                change_type=UpdateTypes.INSERT,
            )

            assert _old_samples(agent, history_id) == before

    def test_folding_history_entries_one_after_another(self):
        """Deleting the newest entry, then the next, then the last one left."""
        with PEPDBAgentContextManager(add_data=True) as agent:
            before = copy.deepcopy(agent.project.get(**TARGET, with_id=True)["samples"])
            first = _save_table(agent, lambda samples: _edit(samples[1]))
            second = _save_table(agent, lambda samples: samples.pop(0))
            third = _save_table(
                agent, lambda samples: samples.append(NEW_SAMPLE.copy())
            )

            agent.project.delete_history(**TARGET, history_id=third)
            agent.project.delete_history(**TARGET, history_id=second)
            assert _old_samples(agent, first) == before

            agent.project.delete_history(**TARGET, history_id=first)
            assert agent.project.get_history(**TARGET).history == []
