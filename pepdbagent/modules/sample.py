import copy
import datetime
import logging

import peprs
from sqlalchemy import and_, select
from sqlalchemy.orm import Session
from sqlalchemy.orm.attributes import flag_modified

from pepdbagent.const import DEFAULT_TAG, PKG_NAME, SAMPLE_TABLE_INDEX_KEY
from pepdbagent.db_utils import (
    BaseEngine,
    HistoryProjects,
    HistorySamples,
    Projects,
    Samples,
    UpdateTypes,
    lock_project_statement,
)
from pepdbagent.exceptions import SampleAlreadyExistsError, SampleNotFoundError
from pepdbagent.utils import generate_guid, order_samples

_LOGGER = logging.getLogger(PKG_NAME)


class PEPDatabaseSample:
    """
    Class that represents Project in Database.

    While using this class, user can create, retrieve, delete, and update projects from database
    """

    def __init__(self, pep_db_engine: BaseEngine):
        """
        Args:
            pep_db_engine: PEPDatabaseAgent engine object.
        """
        self._sa_engine = pep_db_engine.engine
        self._pep_db_engine = pep_db_engine

    def get(
        self,
        namespace: str,
        name: str,
        sample_name: str,
        tag: str = DEFAULT_TAG,
        raw: bool = True,
    ) -> peprs.Sample | dict | None:
        """Retrieve a sample from the database.

        Args:
            namespace: Namespace of the project.
            name: Name of the project.
            sample_name: Name of the sample.
            tag: Tag of the project.
            raw: Return raw dict if True, peprs.Sample object if False.

        Returns:
            Raw sample dict or peprs.Sample object.

        Raises:
            SampleNotFoundError: If the sample does not exist.
        """
        statement_sample = select(Samples).where(
            and_(
                Samples.project_id
                == select(Projects.id)
                .where(
                    and_(
                        Projects.namespace == namespace,
                        Projects.name == name,
                        Projects.tag == tag,
                    ),
                )
                .scalar_subquery(),
                Samples.sample_name == sample_name,
            )
        )
        project_config_statement = select(Projects.config).where(
            and_(
                Projects.namespace == namespace,
                Projects.name == name,
                Projects.tag == tag,
            )
        )

        with Session(self._sa_engine) as session:
            result = session.scalar(statement_sample)
            if result:
                if not raw:
                    config = session.execute(project_config_statement).one_or_none()[0]
                    project = peprs.Project.from_dict(
                        pep_dictionary={
                            "config": config,
                            "samples": [result.sample],
                        }
                    )
                    return project.samples[0]
                else:
                    return result.sample
            else:
                raise SampleNotFoundError(
                    f"Sample {namespace}/{name}:{tag}?{sample_name} not found in the database"
                )

    def update(
        self,
        namespace: str,
        name: str,
        tag: str,
        sample_name: str,
        update_dict: dict,
        full_update: bool = False,
        user: str = None,
    ) -> None:
        """Update a sample in the database.

        Args:
            namespace: Namespace of the project.
            name: Name of the project.
            tag: Tag of the project.
            sample_name: Name of the sample.
            update_dict: Dict of fields to update, e.g., {"sample_name": "s1", "protocol": "rna"}.
            full_update: Replace all sample fields if True, merge if False.
            user: User performing the update (default: namespace).

        Raises:
            SampleNotFoundError: If the sample does not exist.
        """
        statement = select(Samples).where(
            and_(
                Samples.project_id
                == select(Projects.id)
                .where(
                    and_(
                        Projects.namespace == namespace,
                        Projects.name == name,
                        Projects.tag == tag,
                    ),
                )
                .scalar_subquery(),
                Samples.sample_name == sample_name,
            )
        )
        project_statement = lock_project_statement(namespace, name, tag)
        with Session(self._sa_engine) as session:
            project_mapping = session.scalar(project_statement)
            sample_mapping = session.scalar(statement)

            if sample_mapping:
                old_sample = copy.deepcopy(sample_mapping.sample)
                old_parent_guid = sample_mapping.parent_guid

                if full_update:
                    sample_mapping.sample = update_dict
                else:
                    sample_mapping.sample.update(update_dict)
                try:
                    sample_mapping.sample_name = sample_mapping.sample[
                        project_mapping.config.get(
                            SAMPLE_TABLE_INDEX_KEY, "sample_name"
                        )
                    ]
                except KeyError:
                    raise KeyError(
                        f"Sample index key {project_mapping.config.get('sample_table_index', 'sample_name')} not found in sample dict"
                    )

                # This line needed due to: https://github.com/sqlalchemy/sqlalchemy/issues/5218
                flag_modified(sample_mapping, "sample")

                if sample_mapping.sample != old_sample:
                    session.add(
                        HistoryProjects(
                            project_id=project_mapping.id,
                            user=user or namespace,
                            project_yaml=copy.deepcopy(project_mapping.config),
                            sample_changes_mapping=[
                                HistorySamples(
                                    guid=sample_mapping.guid,
                                    parent_guid=old_parent_guid,
                                    sample_json=old_sample,
                                    change_type=UpdateTypes.UPDATE,
                                )
                            ],
                        )
                    )

                project_mapping.last_update_date = datetime.datetime.now(
                    datetime.timezone.utc
                )

                session.commit()
            else:
                raise SampleNotFoundError(
                    f"Sample {namespace}/{name}:{tag}?{sample_name} not found in the database"
                )

    def add(
        self,
        namespace: str,
        name: str,
        tag: str,
        sample_dict: dict,
        overwrite: bool = False,
        user: str = None,
    ) -> None:
        """Add a sample to a project in the database.

        Args:
            namespace: Namespace of the project.
            name: Name of the project.
            tag: Tag of the project.
            sample_dict: Sample data, e.g., {"sample_name": "s1", "protocol": "rna"}.
            overwrite: Overwrite the sample if it already exists.
            user: User performing the update (default: namespace).

        Raises:
            SampleAlreadyExistsError: If the sample exists and overwrite is False.
        """

        with Session(self._sa_engine) as session:
            project_statement = lock_project_statement(namespace, name, tag)
            # project mapping is needed to update number of samples, last_update_date and get sample_index_key
            project_mapping = session.scalar(project_statement)
            try:
                sample_name = sample_dict[
                    project_mapping.config.get(SAMPLE_TABLE_INDEX_KEY, "sample_name")
                ]
            except KeyError:
                raise KeyError(
                    f"Sample index key {project_mapping.config.get('sample_table_index', 'sample_name')} not found in sample dict"
                )
            statement = select(Samples).where(
                and_(
                    Samples.project_id == project_mapping.id,
                    Samples.sample_name == sample_name,
                )
            )
            sample_mapping = session.scalar(statement)

            if sample_mapping and not overwrite:
                raise SampleAlreadyExistsError(
                    f"Sample {namespace}/{name}:{tag}?{sample_name} already exists in the database"
                )
            elif not sample_mapping:
                sample_mapping = Samples(
                    sample=sample_dict,
                    project_id=project_mapping.id,
                    sample_name=sample_name,
                    guid=generate_guid(),
                    parent_guid=self._get_last_sample_guid(session, project_mapping.id),
                )
                project_mapping.number_of_samples += 1
                project_mapping.last_update_date = datetime.datetime.now(
                    datetime.timezone.utc
                )

                session.add(sample_mapping)
                session.add(
                    HistoryProjects(
                        project_id=project_mapping.id,
                        user=user or namespace,
                        project_yaml=copy.deepcopy(project_mapping.config),
                        sample_changes_mapping=[
                            HistorySamples(
                                guid=sample_mapping.guid,
                                parent_guid=sample_mapping.parent_guid,
                                sample_json=sample_mapping.sample,
                                change_type=UpdateTypes.INSERT,
                            )
                        ],
                    )
                )
                session.commit()
                return None

        # Only after the session above has released its lock, since update takes it again
        self.update(
            namespace=namespace,
            name=name,
            tag=tag,
            sample_name=sample_name,
            update_dict=sample_dict,
            full_update=True,
            user=user,
        )

    @staticmethod
    def _get_last_sample_guid(session: Session, project_id: int) -> str | None:
        """Get the guid of the last sample in the project chain.

        Args:
            session: The caller's open session. Opening another while holding the
                project lock can use up the connection pool and stall every request.
            project_id: Database id of the project.

        Returns:
            GUID of the last sample, or None if the project has no samples.
        """
        samples = session.scalars(
            select(Samples).where(Samples.project_id == project_id)
        )
        ordered_samples = order_samples(
            {
                sample.guid: {
                    "sample": sample.sample,
                    "guid": sample.guid,
                    "parent_guid": sample.parent_guid,
                }
                for sample in samples
            }
        )
        if not ordered_samples:
            return None
        return ordered_samples[-1]["guid"]

    def delete(
        self,
        namespace: str,
        name: str,
        tag: str,
        sample_name: str,
        user: str = None,
    ) -> None:
        """Delete a sample from the database.

        Args:
            namespace: Namespace of the project.
            name: Name of the project.
            tag: Tag of the project.
            sample_name: Name of the sample.
            user: User performing the update (default: namespace).

        Raises:
            SampleNotFoundError: If the sample does not exist.
        """
        statement = select(Samples).where(
            and_(
                Samples.project_id
                == select(Projects.id)
                .where(
                    and_(
                        Projects.namespace == namespace,
                        Projects.name == name,
                        Projects.tag == tag,
                    ),
                )
                .scalar_subquery(),
                Samples.sample_name == sample_name,
            )
        )
        project_statement = lock_project_statement(namespace, name, tag)
        with Session(self._sa_engine) as session:
            project_mapping = session.scalar(project_statement)
            sample_mapping = session.scalar(statement)

            if sample_mapping:
                parent_mapping = sample_mapping.parent_mapping
                child_mapping = sample_mapping.child_mapping

                # Going back has to put the row back and hang the next row off it again,
                # so the row after it is recorded as a change too.
                sample_changes = [
                    HistorySamples(
                        guid=sample_mapping.guid,
                        parent_guid=sample_mapping.parent_guid,
                        sample_json=copy.deepcopy(sample_mapping.sample),
                        change_type=UpdateTypes.DELETE,
                    )
                ]
                if child_mapping:
                    sample_changes.append(
                        HistorySamples(
                            guid=child_mapping.guid,
                            parent_guid=sample_mapping.guid,
                            sample_json=copy.deepcopy(child_mapping.sample),
                            change_type=UpdateTypes.UPDATE,
                        )
                    )
                session.add(
                    HistoryProjects(
                        project_id=project_mapping.id,
                        user=user or namespace,
                        project_yaml=copy.deepcopy(project_mapping.config),
                        sample_changes_mapping=sample_changes,
                    )
                )

                session.delete(sample_mapping)
                if child_mapping:
                    child_mapping.parent_mapping = parent_mapping
                project_mapping.number_of_samples -= 1
                project_mapping.last_update_date = datetime.datetime.now(
                    datetime.timezone.utc
                )
                session.commit()
            else:
                raise SampleNotFoundError(
                    f"Sample {namespace}/{name}:{tag}?{sample_name} not found in the database"
                )
