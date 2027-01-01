import copy
import datetime
import logging

import numpy as np
import peprs
from peprs.const import (
    CONFIG_KEY,
    SAMPLE_RAW_DICT_KEY,
    SUBSAMPLE_RAW_DICT_KEY,
)
from sqlalchemy import Select, and_, delete, select
from sqlalchemy.exc import IntegrityError, NoResultFound
from sqlalchemy.orm import Session
from sqlalchemy.orm.attributes import flag_modified

from pepdbagent.const import (
    DEFAULT_TAG,
    DESCRIPTION_KEY,
    LATEST_SCHEMA_VERSION,
    MAX_HISTORY_SAMPLES_NUMBER,
    NAME_KEY,
    PEPHUB_SAMPLE_ID_KEY,
    PKG_NAME,
    SAMPLE_NAME_ATTR,
    SAMPLE_TABLE_INDEX_KEY,
)
from pepdbagent.db_utils import (
    BaseEngine,
    HistoryProjects,
    HistorySamples,
    Projects,
    Samples,
    SchemaRecords,
    SchemaVersions,
    Subsamples,
    UpdateTypes,
    User,
    lock_project_statement,
)
from pepdbagent.exceptions import (
    HistoryBrokenError,
    HistoryNotFoundError,
    PEPDatabaseAgentError,
    ProjectDuplicatedSampleGUIDsError,
    ProjectNotFoundError,
    ProjectUniqueNameError,
    SampleTableUpdateError,
    SchemaDoesNotExistError,
)
from pepdbagent.models import (
    HistoryAnnotationModel,
    HistoryChangeModel,
    ProjectDict,
    UpdateItems,
    UpdateModel,
)
from pepdbagent.utils import (
    create_digest,
    generate_guid,
    order_samples,
    registry_path_converter,
    schema_path_converter,
)

_LOGGER = logging.getLogger(PKG_NAME)


class PEPDatabaseProject:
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
        tag: str = DEFAULT_TAG,
        raw: bool = True,
        with_id: bool = False,
    ) -> peprs.Project | dict | None:
        """Retrieve a project from the database.

        Args:
            namespace: Namespace of the project.
            name: Name of the project.
            tag: Tag of the project.
            raw: Return raw dict if True, peprs.Project object if False.
            with_id: Include pephub_sample_id in each sample dict if True.

        Returns:
            Raw dict or peprs.Project object.

        Raises:
            ProjectNotFoundError: If the project does not exist.
        """
        # name = name.lower()
        namespace = namespace.lower()
        statement = self._create_select_statement(name, namespace, tag)

        try:
            with Session(self._sa_engine) as session:
                found_prj = session.scalar(statement)

                if found_prj:
                    _LOGGER.info(
                        f"Project has been found: {found_prj.namespace}, {found_prj.name}"
                    )
                    subsample_dict = {}
                    if found_prj.subsamples_mapping:
                        for subsample in found_prj.subsamples_mapping:
                            if subsample.subsample_number not in subsample_dict.keys():
                                subsample_dict[subsample.subsample_number] = []
                            subsample_dict[subsample.subsample_number].append(
                                subsample.subsample
                            )
                        subsample_list = list(subsample_dict.values())
                    else:
                        subsample_list = []

                    sample_list = self._get_samples(
                        session=session, prj_id=found_prj.id, with_id=with_id
                    )

                    project_value = {
                        CONFIG_KEY: found_prj.config,
                        SAMPLE_RAW_DICT_KEY: sample_list,
                        SUBSAMPLE_RAW_DICT_KEY: subsample_list,
                    }

                    if raw:
                        return project_value
                    else:
                        project_obj = peprs.Project.from_dict(project_value)
                        return project_obj

                else:
                    raise ProjectNotFoundError(
                        f"No project found for supplied input: '{namespace}/{name}:{tag}'. "
                        f"Did you supply a valid namespace and project?"
                    )

        except NoResultFound:
            raise ProjectNotFoundError

    def _get_samples(self, session: Session, prj_id: int, with_id: bool) -> list[dict]:
        """Get ordered samples from a project using an open session.

        Args:
            session: Open SQLAlchemy session.
            prj_id: Project id.
            with_id: Include pephub_sample_id in each sample dict if True.

        Returns:
            Ordered list of sample dicts.
        """
        result_dict = self._get_samples_dict(prj_id, session, with_id)

        result_dict = order_samples(result_dict)

        ordered_samples_list = [sample["sample"] for sample in result_dict]
        return ordered_samples_list

    @staticmethod
    def _get_samples_dict(prj_id: int, session: Session, with_id: bool) -> dict:
        """Get unordered samples from a project keyed by guid.

        Args:
            prj_id: Project id.
            session: Open SQLAlchemy session.
            with_id: Include pephub_sample_id in each sample dict if True.

        Returns:
            Dict mapping guid → {sample, guid, parent_guid}.
        """
        samples_results = session.scalars(
            select(Samples).where(Samples.project_id == prj_id)
        )
        result_dict = {}
        for sample in samples_results:
            sample_dict = sample.sample
            if with_id:
                sample_dict[PEPHUB_SAMPLE_ID_KEY] = sample.guid

            result_dict[sample.guid] = {
                "sample": sample_dict,
                "guid": sample.guid,
                "parent_guid": sample.parent_guid,
            }

        return result_dict

    @staticmethod
    def _create_select_statement(
        name: str, namespace: str, tag: str = DEFAULT_TAG
    ) -> Select:
        """Create a SELECT statement for a single project.

        Args:
            name: Project name.
            namespace: Project namespace.
            tag: Project tag.

        Returns:
            SQLAlchemy SELECT statement for the Projects table.
        """
        statement = select(Projects)
        statement = statement.where(
            and_(
                Projects.namespace == namespace,
                Projects.name == name,
                Projects.tag == tag,
            )
        )
        return statement

    def get_by_rp(
        self,
        registry_path: str,
        raw: bool = False,
    ) -> peprs.Project | dict | None:
        """Retrieve a project from the database by registry path.

        Args:
            registry_path: Registry path, e.g., "namespace/name:tag".
            raw: Return raw dict if True, peprs.Project object if False.

        Returns:
            Raw dict or peprs.Project object.

        Raises:
            ProjectNotFoundError: If the project does not exist.
        """
        namespace, name, tag = registry_path_converter(registry_path)
        return self.get(namespace=namespace, name=name, tag=tag, raw=raw)

    def delete(
        self,
        namespace: str = None,
        name: str = None,
        tag: str = None,
    ) -> None:
        """Delete a project from the database.

        Args:
            namespace: Project namespace.
            name: Project name.
            tag: Project tag.

        Raises:
            ProjectNotFoundError: If the project does not exist.
        """
        # name = name.lower()
        namespace = namespace.lower()

        if not self.exists(namespace=namespace, name=name, tag=tag):
            raise ProjectNotFoundError(
                f"Can't delete unexciting project: '{namespace}/{name}:{tag}'."
            )

        with Session(self._sa_engine) as session:
            session.execute(
                delete(Projects).where(
                    and_(
                        Projects.namespace == namespace,
                        Projects.name == name,
                        Projects.tag == tag,
                    )
                )
            )

            statement = select(User).where(User.namespace == namespace)
            user = session.scalar(statement)
            if user:
                user.number_of_projects -= 1
                session.commit()

    def delete_by_rp(
        self,
        registry_path: str,
    ) -> None:
        """Delete a project from the database by registry path.

        Args:
            registry_path: Registry path of the project, e.g., "namespace/name:tag".

        Raises:
            ProjectNotFoundError: If the project does not exist.
        """
        namespace, name, tag = registry_path_converter(registry_path)
        return self.delete(namespace=namespace, name=name, tag=tag)

    def create(
        self,
        project: peprs.Project | dict,
        namespace: str,
        name: str = None,
        tag: str = DEFAULT_TAG,
        description: str = None,
        is_private: bool = False,
        pop: bool = False,
        pep_schema: str = None,
        overwrite: bool = False,
        update_only: bool = False,
        record_history: bool = True,
    ) -> None:
        """Upload a project to the database.

        Args:
            project: peprs.Project or dict with config, samples, and subsamples keys.
            namespace: Namespace to upload to.
            name: Project name (default: taken from project config).
            tag: Project tag.
            description: Project description.
            is_private: Mark project as private if True.
            pop: Mark as a PEP-of-PEPs (POP) if True.
            pep_schema: Schema to associate, e.g., "namespace/name".
            overwrite: Overwrite the project if it already exists.
            update_only: Update the project if it exists; do nothing otherwise.
            record_history: Keep the replaced version in the project's history when
                overwriting. Set False for bulk loaders that re-upload generated
                projects, where a copy of every old and new row per run is not worth
                its storage. The project's older history is cleared either way,
                because an unrecorded overwrite would leave it unopenable.

        Raises:
            ProjectUniqueNameError: If the project already exists and overwrite is False.
            SchemaDoesNotExistError: If pep_schema is provided but does not exist.
        """
        if isinstance(project, peprs.Project):
            proj_dict = project.to_dict(raw=True, by_sample=True)
        elif isinstance(project, dict):
            # verify if the dictionary has all necessary elements.
            # samples should be always presented as list of dicts (orient="records"))
            _LOGGER.warning(
                f"Project f{namespace}/{name}:{tag} is provided as dictionary. Project won't be validated."
            )
            proj_dict = ProjectDict(**project).model_dump(by_alias=True)
        else:
            raise PEPDatabaseAgentError(
                "Project has to be peprs.Project object or dictionary with PEP elements"
            )

        if not description:
            if isinstance(project, peprs.Project):
                description = project.description or ""
            else:
                description = proj_dict.get(CONFIG_KEY, {}).get(DESCRIPTION_KEY, "")
        proj_dict[CONFIG_KEY][DESCRIPTION_KEY] = description

        namespace = namespace.lower()
        if name:
            proj_name = name.lower()
        elif proj_dict[CONFIG_KEY][NAME_KEY]:
            proj_name = proj_dict[CONFIG_KEY][NAME_KEY].lower()
        else:
            raise ValueError(
                "Name of the project wasn't provided. Project will not be uploaded."
            )

        proj_dict[CONFIG_KEY][NAME_KEY] = proj_name

        proj_digest = create_digest(proj_dict)
        try:
            number_of_samples = len(project.samples)
        except AttributeError:
            number_of_samples = len(proj_dict[SAMPLE_RAW_DICT_KEY])

        if pep_schema:
            schema_namespace, schema_name, schema_version = schema_path_converter(
                pep_schema
            )
            with Session(self._sa_engine) as session:
                if schema_version == LATEST_SCHEMA_VERSION:
                    schema_mapping = session.scalar(
                        select(SchemaVersions)
                        .join(
                            SchemaRecords, SchemaRecords.id == SchemaVersions.schema_id
                        )
                        .where(
                            and_(
                                SchemaRecords.namespace == schema_namespace,
                                SchemaRecords.name == schema_name,
                            )
                        )
                        .order_by(SchemaVersions.version.desc())
                    )

                else:
                    where_clause = and_(
                        SchemaRecords.namespace == schema_namespace,
                        SchemaRecords.name == schema_name,
                        SchemaVersions.version == schema_version,
                    )

                    schema_mapping = session.scalar(
                        select(SchemaVersions).join(SchemaRecords).where(where_clause)
                    )
                if not schema_mapping:
                    raise SchemaDoesNotExistError(
                        f"Schema {schema_namespace}/{schema_name} does not exist. "
                        f"Project won't be uploaded."
                    )
                pep_schema = schema_mapping.id

        if update_only:
            _LOGGER.info(
                f"Update_only argument is set True. Updating project {proj_name} ..."
            )
            self._overwrite(
                project_dict=proj_dict,
                namespace=namespace,
                proj_name=proj_name,
                tag=tag,
                project_digest=proj_digest,
                number_of_samples=number_of_samples,
                private=is_private,
                pep_schema=pep_schema,
                description=description,
                pop=pop,
                record_history=record_history,
            )
            return None
        else:
            try:
                _LOGGER.info(f"Uploading {namespace}/{proj_name}:{tag} project...")
                new_prj = Projects(
                    namespace=namespace,
                    name=proj_name,
                    tag=tag,
                    digest=proj_digest,
                    config=proj_dict[CONFIG_KEY],
                    number_of_samples=number_of_samples,
                    private=is_private,
                    submission_date=datetime.datetime.now(datetime.timezone.utc),
                    last_update_date=datetime.datetime.now(datetime.timezone.utc),
                    # pep_schema=pep_schema,
                    schema_id=pep_schema,
                    description=description,
                    pop=pop,
                )

                self._add_samples_to_project(
                    new_prj,
                    proj_dict[SAMPLE_RAW_DICT_KEY],
                    sample_table_index=proj_dict[CONFIG_KEY].get(
                        SAMPLE_TABLE_INDEX_KEY, SAMPLE_NAME_ATTR
                    ),
                )

                if proj_dict.get(SUBSAMPLE_RAW_DICT_KEY):
                    subsamples = proj_dict[SUBSAMPLE_RAW_DICT_KEY]
                    self._add_subsamples_to_project(new_prj, subsamples)

                with Session(self._sa_engine) as session:
                    user = session.scalar(
                        select(User).where(User.namespace == namespace)
                    )

                    if not user:
                        user = User(namespace=namespace)
                        session.add(user)
                        session.commit()

                    user.number_of_projects += 1

                    session.add(new_prj)
                    session.commit()

                return None

            except IntegrityError:
                if overwrite:
                    self._overwrite(
                        project_dict=proj_dict,
                        namespace=namespace,
                        proj_name=proj_name,
                        tag=tag,
                        project_digest=proj_digest,
                        number_of_samples=number_of_samples,
                        private=is_private,
                        pep_schema=pep_schema,
                        description=description,
                        pop=pop,
                        record_history=record_history,
                    )
                    return None

                else:
                    raise ProjectUniqueNameError(
                        "Namespace, name and tag already exists. Project won't be "
                        "uploaded. Solution: Set overwrite value as True"
                        " (project will be overwritten), or change tag!"
                    )

    def _overwrite(
        self,
        project_dict: dict,
        namespace: str,
        proj_name: str,
        tag: str,
        project_digest: str,
        number_of_samples: int,
        private: bool = False,
        pep_schema: int = None,
        description: str = "",
        pop: bool = False,
        record_history: bool = True,
    ) -> None:
        """Overwrite an existing project with new content.

        Args:
            project_dict: Full project dict (config, samples, subsamples).
            namespace: Project namespace.
            proj_name: Project name.
            tag: Project tag.
            project_digest: Pre-computed digest.
            number_of_samples: Sample count.
            private: Mark as private if True.
            pep_schema: Schema id to associate (integer FK).
            description: Project description.
            pop: Mark as POP if True.

        Raises:
            ProjectNotFoundError: If the project does not exist.
        """
        proj_name = proj_name.lower()
        namespace = namespace.lower()
        if self.exists(namespace=namespace, name=proj_name, tag=tag):
            _LOGGER.info(f"Updating {proj_name} project...")
            statement = lock_project_statement(namespace, proj_name, tag)

            with Session(self._sa_engine) as session:
                found_prj = session.scalar(statement)

                if not found_prj:
                    raise ProjectNotFoundError(
                        "Project does not exist! No project will be updated!"
                    )

                _LOGGER.debug(
                    f"Project has been found: {found_prj.namespace}, {found_prj.name}"
                )

                old_config = copy.deepcopy(found_prj.config)
                old_samples = [
                    HistorySamples(
                        guid=sample.guid,
                        parent_guid=sample.parent_guid,
                        sample_json=sample.sample,
                        change_type=UpdateTypes.DELETE,
                    )
                    for sample in found_prj.samples_mapping
                ]

                found_prj.digest = project_digest
                found_prj.number_of_samples = number_of_samples
                found_prj.private = private
                # found_prj.pep_schema = pep_schema
                found_prj.schema_id = pep_schema
                found_prj.config = project_dict[CONFIG_KEY]
                found_prj.description = description
                found_prj.last_update_date = datetime.datetime.now(
                    datetime.timezone.utc
                )
                # An overwrite that doesn't ask for a POP must not quietly turn one
                # into a plain PEP: callers that only replace the content leave `pop`
                # at its default. Clearing the flag is done through `update`.
                found_prj.pop = pop or bool(found_prj.pop)

                # Deleting old samples and subsamples
                if found_prj.samples_mapping:
                    for sample in found_prj.samples_mapping:
                        _LOGGER.debug(f"deleting samples: {str(sample)}")
                        session.delete(sample)

                if found_prj.subsamples_mapping:
                    for subsample in found_prj.subsamples_mapping:
                        _LOGGER.debug(f"deleting subsamples: {str(subsample)}")
                        session.delete(subsample)

                # Adding new samples and subsamples
                new_samples = self._add_samples_to_project(
                    found_prj,
                    project_dict[SAMPLE_RAW_DICT_KEY],
                    sample_table_index=project_dict[CONFIG_KEY].get(
                        SAMPLE_TABLE_INDEX_KEY, SAMPLE_NAME_ATTR
                    ),
                )

                if project_dict.get(SUBSAMPLE_RAW_DICT_KEY):
                    self._add_subsamples_to_project(
                        found_prj, project_dict[SUBSAMPLE_RAW_DICT_KEY]
                    )

                # An overwrite replaces every row, so going back means putting the old rows
                # back and taking the new ones away. Without this the older history entries
                # point at rows that no longer exist and the old version cannot be opened.
                sample_changes = old_samples + [
                    HistorySamples(
                        guid=sample.guid,
                        parent_guid=sample.parent_guid,
                        sample_json=sample.sample,
                        change_type=UpdateTypes.INSERT,
                    )
                    for sample in new_samples
                ]
                if not record_history:
                    _LOGGER.info(
                        "record_history is False, so this overwrite, and the project's "
                        "older history, won't be kept."
                    )
                    self._delete_all_history(session, found_prj.id)
                elif len(sample_changes) > MAX_HISTORY_SAMPLES_NUMBER:
                    _LOGGER.warning(
                        f"More than {MAX_HISTORY_SAMPLES_NUMBER} samples changed at once. "
                        f"This change, and the project's older history, won't be kept."
                    )
                    self._delete_all_history(session, found_prj.id)
                else:
                    session.add(
                        HistoryProjects(
                            project_id=found_prj.id,
                            user=namespace,
                            project_yaml=old_config,
                            sample_changes_mapping=sample_changes,
                        )
                    )

                session.commit()

            _LOGGER.info(
                f"Project '{namespace}/{proj_name}:{tag}' has been successfully updated!"
            )
            return None

        else:
            raise ProjectNotFoundError(
                "Project does not exist! No project will be updated!"
            )

    def update(
        self,
        update_dict: dict | UpdateItems,
        namespace: str,
        name: str,
        tag: str = DEFAULT_TAG,
        user: str = None,
    ) -> None:
        """Update specific fields of a project.

        Args:
            update_dict: Fields to update — any combination of project, is_private, tag, name,
                description, pep_schema, config, samples, subsamples, pop.
            namespace: Project namespace.
            name: Project name.
            tag: Project tag.
            user: User performing the update (default: namespace).

        Raises:
            ProjectNotFoundError: If the project does not exist.
        """
        if self.exists(namespace=namespace, name=name, tag=tag):
            if isinstance(update_dict, UpdateItems):
                update_values = update_dict
            else:
                if "project" in update_dict:
                    project_dict = update_dict.pop("project").to_dict(
                        raw=True, by_sample=True
                    )
                    update_dict["config"] = project_dict[CONFIG_KEY]
                    update_dict["samples"] = project_dict[SAMPLE_RAW_DICT_KEY]
                    update_dict["subsamples"] = project_dict.get(
                        SUBSAMPLE_RAW_DICT_KEY, []
                    )

                update_values = UpdateItems(**update_dict)

            update_values = self.__create_update_dict(update_values)

            statement = lock_project_statement(namespace, name, tag)

            with Session(self._sa_engine) as session:
                found_prj: Projects = session.scalar(statement)

                if not found_prj:
                    raise ProjectNotFoundError(
                        f"Pep {namespace}/{name}:{tag} was not found. No items will be updated!"
                    )

                # For the history. The loop below changes the config in place
                old_config = copy.deepcopy(found_prj.config)

                self._convert_update_schema_id(session, update_values)

                for k, v in update_values.items():
                    if getattr(found_prj, k) != v:
                        setattr(found_prj, k, v)

                        # standardizing project name
                        if k == NAME_KEY:
                            if "config" in update_values:
                                update_values["config"][NAME_KEY] = v
                            else:
                                found_prj.config[NAME_KEY] = v
                                flag_modified(found_prj, "config")
                            found_prj.name = found_prj.config[NAME_KEY]

                        if k == DESCRIPTION_KEY:
                            if "config" in update_values:
                                update_values["config"][DESCRIPTION_KEY] = v
                            else:
                                found_prj.config[DESCRIPTION_KEY] = v
                                # This line needed due to: https://github.com/sqlalchemy/sqlalchemy/issues/5218
                                flag_modified(found_prj, "config")

                if "samples" in update_dict:
                    if PEPHUB_SAMPLE_ID_KEY not in update_dict["samples"][0]:
                        raise SampleTableUpdateError(
                            f"pephub_sample_id '{PEPHUB_SAMPLE_ID_KEY}' is missing in samples."
                            f"Please provide it to update samples, or use overwrite method."
                        )
                    new_history = HistoryProjects(
                        project_id=found_prj.id,
                        user=user or namespace,
                        project_yaml=old_config,
                    )

                    self._update_samples(
                        session,
                        project_id=found_prj.id,
                        samples_list=update_dict["samples"],
                        sample_name_key=update_dict["config"].get(
                            SAMPLE_TABLE_INDEX_KEY, "sample_name"
                        ),
                        history_sa_model=new_history,
                    )

                    # History costs the number of changed rows, not the project size, so the
                    # limit is counted after the changes are known. A change left out of history
                    # makes every older entry wrong, since going back replays all later changes,
                    # so the older entries go too.
                    if (
                        len(new_history.sample_changes_mapping)
                        > MAX_HISTORY_SAMPLES_NUMBER
                    ):
                        _LOGGER.warning(
                            f"More than {MAX_HISTORY_SAMPLES_NUMBER} samples changed at once. "
                            f"This change, and the project's older history, won't be kept."
                        )
                        self._delete_all_history(session, found_prj.id)
                    else:
                        session.add(new_history)

                    found_prj.number_of_samples = len(update_dict["samples"])

                    # The digest describes the sample table, so a save that changes the
                    # table has to recompute it. `_update_samples` has already dropped
                    # the sample ids, which are not part of the digest, but drop them
                    # again so this does not depend on that.
                    found_prj.digest = create_digest(
                        {
                            SAMPLE_RAW_DICT_KEY: [
                                {
                                    key: value
                                    for key, value in sample.items()
                                    if key != PEPHUB_SAMPLE_ID_KEY
                                }
                                for sample in update_dict["samples"]
                            ]
                        }
                    )

                if "subsamples" in update_dict:
                    if found_prj.subsamples_mapping:
                        for subsample in found_prj.subsamples_mapping:
                            _LOGGER.debug(f"deleting subsamples: {str(subsample)}")
                            session.delete(subsample)

                    # Adding new subsamples
                    if update_dict["subsamples"]:
                        self._add_subsamples_to_project(
                            found_prj, update_dict["subsamples"]
                        )

                found_prj.last_update_date = datetime.datetime.now(
                    datetime.timezone.utc
                )

                session.commit()

            return None

        else:
            raise ProjectNotFoundError("No items will be updated!")

    @staticmethod
    def _convert_update_schema_id(session: Session, update_values: dict) -> None:
        """Resolve pep_schema path to a schema_id in the update dict.

        Args:
            session: Open SQLAlchemy session.
            update_values: Update dict that may contain a "pep_schema" key.

        Raises:
            SchemaDoesNotExistError: If the schema path does not resolve to an existing schema.
        """
        if "pep_schema" in update_values:
            schema_namespace, schema_name, schema_version = schema_path_converter(
                update_values["pep_schema"]
            )
            if schema_version == LATEST_SCHEMA_VERSION:
                schema_mapping = session.scalar(
                    select(SchemaVersions)
                    .join(SchemaRecords, SchemaRecords.id == SchemaVersions.schema_id)
                    .where(
                        and_(
                            SchemaRecords.namespace == schema_namespace,
                            SchemaRecords.name == schema_name,
                        )
                    )
                    .order_by(SchemaVersions.version.desc())
                )

            else:
                where_clause = and_(
                    SchemaRecords.namespace == schema_namespace,
                    SchemaRecords.name == schema_name,
                    SchemaVersions.version == schema_version,
                )

                schema_mapping = session.scalar(
                    select(SchemaVersions).join(SchemaRecords).where(where_clause)
                )
            if not schema_mapping:
                raise SchemaDoesNotExistError(
                    f"Schema {schema_namespace}/{schema_name} does not exist. "
                    f"Project won't be updated."
                )
            update_values["schema_id"] = schema_mapping.id
            del update_values["pep_schema"]

    @staticmethod
    def _update_samples(
        session: Session,
        project_id: int,
        samples_list: list[dict[str, str]],
        sample_name_key: str = "sample_name",
        history_sa_model: HistoryProjects | None = None,
    ) -> None:
        """Update samples in a project using a linked-list diff approach.

        Finds differences between old and new sample lists, then applies inserts, updates,
        deletes, and order changes.

        Args:
            session: The caller's session, holding the project lock. The caller commits.
            project_id: Project id in the database.
            samples_list: New list of sample dicts (must include pephub_sample_id).
            sample_name_key: Sample table index key.
            history_sa_model: HistoryProjects row to append change records to.

        Raises:
            ProjectDuplicatedSampleGUIDsError: If any pephub_sample_id is duplicated.
        """

        old_samples = session.scalars(
            select(Samples).where(Samples.project_id == project_id)
        )

        old_samples_mapping: dict = {sample.guid: sample for sample in old_samples}

        # old_child_parent_id needed because of the parent_guid is sometimes set to none in sqlalchemy mapping :( bug
        old_child_parent_id: dict[str, str] = {
            child: mapping.parent_guid for child, mapping in old_samples_mapping.items()
        }

        old_samples_ids_set: set = set(old_samples_mapping.keys())
        new_samples_ids_list: list = [
            new_sample[PEPHUB_SAMPLE_ID_KEY]
            for new_sample in samples_list
            if new_sample[PEPHUB_SAMPLE_ID_KEY] != ""
            and new_sample[PEPHUB_SAMPLE_ID_KEY] is not None
        ]
        new_samples_ids_set: set = set(new_samples_ids_list)
        new_samples_dict: dict = {
            new_sample[PEPHUB_SAMPLE_ID_KEY] or generate_guid(): new_sample
            for new_sample in samples_list
        }

        if len(new_samples_ids_list) != len(new_samples_ids_set):
            raise ProjectDuplicatedSampleGUIDsError(
                f"Samples have to have unique pephub_sample_id: '{PEPHUB_SAMPLE_ID_KEY}'."
                f"If ids are duplicated, overwrite the project."
            )

        # Check if something was deleted:
        deleted_ids = old_samples_ids_set - new_samples_ids_set

        del new_samples_ids_list, new_samples_ids_set

        for remove_id in deleted_ids:
            if history_sa_model:
                history_sa_model.sample_changes_mapping.append(
                    HistorySamples(
                        guid=old_samples_mapping[remove_id].guid,
                        parent_guid=old_child_parent_id[remove_id],
                        sample_json=old_samples_mapping[remove_id].sample,
                        change_type=UpdateTypes.DELETE,
                    )
                )
            session.delete(old_samples_mapping[remove_id])

        parent_id = None
        parent_mapping = None

        # Main loop to update samples
        for current_id, sample_value in new_samples_dict.items():
            new_sample = None
            del sample_value[PEPHUB_SAMPLE_ID_KEY]

            if current_id not in old_samples_ids_set:
                new_sample = Samples(
                    sample=sample_value,
                    guid=current_id,
                    sample_name=sample_value[sample_name_key],
                    project_id=project_id,
                    parent_mapping=parent_mapping,
                )
                session.add(new_sample)

                if history_sa_model:
                    history_sa_model.sample_changes_mapping.append(
                        HistorySamples(
                            guid=new_sample.guid,
                            parent_guid=new_sample.parent_guid,
                            sample_json=new_sample.sample,
                            change_type=UpdateTypes.INSERT,
                        )
                    )

            else:
                current_history = None
                if old_samples_mapping[current_id].sample != sample_value:
                    if history_sa_model:
                        current_history = HistorySamples(
                            guid=old_samples_mapping[current_id].guid,
                            parent_guid=old_child_parent_id[current_id],
                            sample_json=old_samples_mapping[current_id].sample,
                            change_type=UpdateTypes.UPDATE,
                        )

                    old_samples_mapping[current_id].sample = sample_value
                    old_samples_mapping[current_id].sample_name = sample_value[
                        sample_name_key
                    ]

                # Compare with `old_child_parent_id`, not with the mapping: deleting the parent
                # blanks the mapping's parent_guid, and the move would be left out of history.
                # History needs the old parent, since it is used to go back.
                if old_child_parent_id[current_id] != parent_id:
                    if history_sa_model and not current_history:
                        current_history = HistorySamples(
                            guid=old_samples_mapping[current_id].guid,
                            parent_guid=old_child_parent_id[current_id],
                            sample_json=old_samples_mapping[current_id].sample,
                            change_type=UpdateTypes.UPDATE,
                        )
                    old_samples_mapping[current_id].parent_mapping = parent_mapping

                if history_sa_model and current_history:
                    history_sa_model.sample_changes_mapping.append(current_history)

            parent_id = current_id
            parent_mapping = new_sample or old_samples_mapping[current_id]

    @staticmethod
    def __create_update_dict(update_values: UpdateItems) -> dict:
        """Build a normalised update dict from an UpdateItems model.

        Args:
            update_values: UpdateItems with fields to apply.

        Returns:
            Dict of field→value pairs ready for setattr on the Projects row.
        """
        update_final = UpdateModel.model_construct()

        if update_values.name is not None:
            if update_values.config is not None:
                update_values.config[NAME_KEY] = update_values.name
            update_final = UpdateModel(
                name=update_values.name,
                **update_final.model_dump(exclude_unset=True),
            )

        if update_values.description is not None:
            if update_values.config is not None:
                update_values.config[DESCRIPTION_KEY] = update_values.description
            update_final = UpdateModel(
                description=update_values.description,
                **update_final.model_dump(exclude_unset=True),
            )
        if update_values.config is not None:
            update_final = UpdateModel(
                config=update_values.config,
                **update_final.model_dump(exclude_unset=True),
            )
            name = update_values.config.get(NAME_KEY)
            description = update_values.config.get(DESCRIPTION_KEY)
            if name:
                update_final = UpdateModel(
                    name=name,
                    **update_final.model_dump(exclude_unset=True, exclude={NAME_KEY}),
                )
            if description:
                update_final = UpdateModel(
                    description=description,
                    **update_final.model_dump(
                        exclude_unset=True, exclude={DESCRIPTION_KEY}
                    ),
                )

        if update_values.tag is not None:
            update_final = UpdateModel(
                tag=update_values.tag, **update_final.model_dump(exclude_unset=True)
            )

        if update_values.is_private is not None:
            update_final = UpdateModel(
                is_private=update_values.is_private,
                **update_final.model_dump(exclude_unset=True),
            )
        if update_values.pop is not None:
            update_final = UpdateModel(
                pop=update_values.pop,
                **update_final.model_dump(exclude_unset=True),
            )

        if update_values.pep_schema is not None:
            update_final = UpdateModel(
                pep_schema=update_values.pep_schema,
                **update_final.model_dump(exclude_unset=True),
            )

        if update_values.number_of_samples is not None:
            update_final = UpdateModel(
                number_of_samples=update_values.number_of_samples,
                **update_final.model_dump(exclude_unset=True),
            )

        return update_final.model_dump(exclude_unset=True, exclude_none=True)

    def exists(
        self,
        namespace: str,
        name: str,
        tag: str = DEFAULT_TAG,
    ) -> bool:
        """Check if a project exists in the database.

        Args:
            namespace: Project namespace.
            name: Project name.
            tag: Project tag.

        Returns:
            True if the project exists.
        """

        statement = select(Projects.id)
        statement = statement.where(
            and_(
                Projects.namespace == namespace,
                Projects.name == name,
                Projects.tag == tag,
            )
        )
        found_prj = self._pep_db_engine.session_execute(statement).all()

        if len(found_prj) > 0:
            return True
        else:
            return False

    @staticmethod
    def _add_samples_to_project(
        projects_sa: Projects,
        samples: list[dict],
        sample_table_index: str = "sample_name",
    ) -> list[Samples]:
        """Append sample rows to a Projects ORM object.

        Args:
            projects_sa: Projects ORM object in an open session.
            samples: List of sample dicts to add.
            sample_table_index: Column name to use as the sample identifier.

        Returns:
            The sample rows that were added, in order.
        """
        added_samples = []
        previous_sample_guid = None
        for sample in samples:
            sample = Samples(
                sample=sample,
                sample_name=sample.get(sample_table_index),
                parent_guid=previous_sample_guid,
                guid=generate_guid(),
            )
            projects_sa.samples_mapping.append(sample)
            added_samples.append(sample)
            previous_sample_guid = sample.guid

        return added_samples

    @staticmethod
    def _add_subsamples_to_project(
        projects_sa: Projects, subsamples: list[list[dict]]
    ) -> None:
        """Append subsample rows to a Projects ORM object.

        Args:
            projects_sa: Projects ORM object in an open session.
            subsamples: List of subsample groups (list of list of dicts).
        """
        for i, subs in enumerate(subsamples):
            for row_number, sub_item in enumerate(subs):
                projects_sa.subsamples_mapping.append(
                    Subsamples(
                        subsample=sub_item, subsample_number=i, row_number=row_number
                    )
                )

    def get_project_id(self, namespace: str, name: str, tag: str) -> int | None:
        """Get the database id of a project.

        Args:
            namespace: Project namespace.
            name: Project name.
            tag: Project tag.

        Returns:
            Project id, or None if the project does not exist.
        """
        statement = select(Projects.id).where(
            and_(
                Projects.namespace == namespace,
                Projects.name == name,
                Projects.tag == tag,
            )
        )
        with Session(self._sa_engine) as session:
            result = session.execute(statement).one_or_none()

        if result:
            return result[0]
        return None

    def fork(
        self,
        original_namespace: str,
        original_name: str,
        original_tag: str,
        fork_namespace: str,
        fork_name: str = None,
        fork_tag: str = None,
        description: str = None,
        private: bool = False,
    ) -> None:
        """Fork a project into a new namespace.

        Args:
            original_namespace: Namespace of the source project.
            original_name: Name of the source project.
            original_tag: Tag of the source project.
            fork_namespace: Target namespace.
            fork_name: Name for the fork (default: same as original).
            fork_tag: Tag for the fork (default: same as original).
            description: Description for the fork.
            private: Mark fork as private if True.

        Raises:
            ProjectNotFoundError: If the source project does not exist.
        """

        # create() lowercases these, and the fork is looked up again below
        original_namespace = original_namespace.lower()
        original_name = original_name.lower()
        fork_namespace = fork_namespace.lower()
        fork_name = (fork_name or original_name).lower()
        fork_tag = fork_tag or original_tag

        self.create(
            project=self.get(
                namespace=original_namespace,
                name=original_name,
                tag=original_tag,
                raw=True,
            ),
            namespace=fork_namespace,
            name=fork_name,
            tag=fork_tag,
            description=description or None,
            is_private=private,
        )
        original_statement = select(Projects).where(
            and_(
                Projects.namespace == original_namespace,
                Projects.name == original_name,
                Projects.tag == original_tag,
            )
        )
        fork_statement = select(Projects).where(
            and_(
                Projects.namespace == fork_namespace,
                Projects.name == fork_name,
                Projects.tag == fork_tag,
            )
        )

        with Session(self._sa_engine) as session:
            original_prj = session.scalar(original_statement)
            fork_prj = session.scalar(fork_statement)

            fork_prj.forked_from_id = original_prj.id
            fork_prj.pop = original_prj.pop
            fork_prj.submission_date = original_prj.submission_date
            fork_prj.schema_id = original_prj.schema_id
            fork_prj.description = description or original_prj.description

            session.commit()

    def get_config(self, namespace: str, name: str, tag: str) -> dict | None:
        """Get the config dict for a project.

        Args:
            namespace: Project namespace.
            name: Project name.
            tag: Project tag.

        Returns:
            Config dict, or None if the project does not exist.
        """
        statement = select(Projects.config).where(
            and_(
                Projects.namespace == namespace,
                Projects.name == name,
                Projects.tag == tag,
            )
        )
        with Session(self._sa_engine) as session:
            result = session.execute(statement).one_or_none()

        if result:
            return result[0]
        return None

    def get_subsamples(self, namespace: str, name: str, tag: str) -> list | None:
        """Get the subsample list for a project.

        Args:
            namespace: Project namespace.
            name: Project name.
            tag: Project tag.

        Returns:
            List of subsample groups, or an empty list if there are no subsamples.

        Raises:
            ProjectNotFoundError: If the project does not exist.
        """
        statement = self._create_select_statement(name, namespace, tag)

        with Session(self._sa_engine) as session:
            found_prj = session.scalar(statement)

            if found_prj:
                _LOGGER.info(
                    f"Project has been found: {found_prj.namespace}, {found_prj.name}"
                )
                subsample_dict = {}
                if found_prj.subsamples_mapping:
                    for subsample in found_prj.subsamples_mapping:
                        if subsample.subsample_number not in subsample_dict.keys():
                            subsample_dict[subsample.subsample_number] = []
                        subsample_dict[subsample.subsample_number].append(
                            subsample.subsample
                        )
                    return list(subsample_dict.values())
                else:
                    return []
            else:
                raise ProjectNotFoundError(
                    f"No project found for supplied input: '{namespace}/{name}:{tag}'. "
                    f"Did you supply a valid namespace and project?"
                )

    def get_samples(
        self,
        namespace: str,
        name: str,
        tag: str,
        raw: bool = True,
        with_ids: bool = False,
    ) -> list:
        """Get samples for a project.

        Args:
            namespace: Project namespace.
            name: Project name.
            tag: Project tag.
            raw: Return raw dicts if True, records-orient pandas dicts if False.
            with_ids: Include pephub_sample_id in each sample if True.

        Returns:
            List of sample dicts.
        """
        if raw:
            return self.get(
                namespace=namespace, name=name, tag=tag, raw=True, with_id=with_ids
            ).get(SAMPLE_RAW_DICT_KEY)
        return (
            self.get(
                namespace=namespace, name=name, tag=tag, raw=False, with_id=with_ids
            )
            .to_pandas()
            .replace({np.nan: None})
            .to_dict(orient="records")
        )

    def get_history(
        self, namespace: str, name: str, tag: str
    ) -> HistoryAnnotationModel:
        """Get the list of history entries for a project.

        Args:
            namespace: Project namespace.
            name: Project name.
            tag: Project tag.

        Returns:
            HistoryAnnotationModel with a list of HistoryChangeModel entries.
        """

        with Session(self._sa_engine) as session:
            statement = (
                select(HistoryProjects)
                .where(
                    HistoryProjects.project_id
                    == select(Projects.id)
                    .where(
                        and_(
                            Projects.namespace == namespace,
                            Projects.name == name,
                            Projects.tag == tag,
                        )
                    )
                    .scalar_subquery()
                )
                .order_by(HistoryProjects.update_time.desc())
            )
            results = session.scalars(statement)
            return_results: list = []

            if results:
                for result in results:
                    return_results.append(
                        HistoryChangeModel(
                            change_id=result.id,
                            change_date=result.update_time,
                            user=result.user,
                        )
                    )
            return HistoryAnnotationModel(
                namespace=namespace,
                name=name,
                tag=tag,
                history=return_results,
            )

    def get_project_from_history(
        self,
        namespace: str,
        name: str,
        tag: str,
        history_id: int,
        raw: bool = True,
        with_id: bool = False,
    ) -> dict | peprs.Project:
        """Reconstruct a project at a past history checkpoint.

        Args:
            namespace: Project namespace.
            name: Project name.
            tag: Project tag.
            history_id: Id of the history entry to restore to.
            raw: Return raw dict if True, peprs.Project object if False.
            with_id: Include pephub_sample_id in each sample if True.

        Returns:
            Raw dict or peprs.Project at the requested history state.

        Raises:
            ProjectNotFoundError: If the project does not exist.
            HistoryNotFoundError: If the history entry does not exist.
        """

        with Session(self._sa_engine) as session:
            project_mapping = session.scalar(
                select(Projects).where(
                    and_(
                        Projects.namespace == namespace,
                        Projects.name == name,
                        Projects.tag == tag,
                    )
                )
            )
            if not project_mapping:
                raise ProjectNotFoundError(
                    f"No project found for supplied input: '{namespace}/{name}:{tag}'. "
                    f"Did you supply a valid namespace and project?"
                )

            sample_dict = self._get_samples_dict(
                prj_id=project_mapping.id, session=session, with_id=True
            )

            main_history = session.scalar(
                select(HistoryProjects)
                .where(
                    and_(
                        HistoryProjects.project_id == project_mapping.id,
                        HistoryProjects.id == history_id,
                    )
                )
                .order_by(HistoryProjects.update_time.desc())
            )
            if not main_history:
                raise HistoryNotFoundError(
                    f"No history found for supplied input: '{namespace}/{name}:{tag}'. "
                    f"Did you supply a valid history id?"
                )

            changes_mappings = session.scalars(
                select(HistoryProjects)
                .where(
                    and_(
                        HistoryProjects.project_id == project_mapping.id,
                    )
                )
                .order_by(HistoryProjects.update_time.desc())
            )

            # Changes mapping is a ordered list from most early to latest changes
            # We have to loop through each change and apply it to the sample list
            # It should be done before we found the history_id that user is looking for
            project_config = None

            for result in changes_mappings:
                sample_dict = self._apply_history_changes(sample_dict, result)

                if result.id == history_id:
                    project_config = result.project_yaml
                    break

        # Samples are a linked list, so a chain with no start, or one that does not
        # reach every row, means the replay did not add up. That happens on history
        # written before 0.13.2, which could drop a row's change of position. Returning
        # the rows that happen to be reachable would hide the loss, and `restore` would
        # then delete the rest of the project.
        try:
            samples_list = order_samples(sample_dict)
        except ValueError as error:
            raise HistoryBrokenError(
                f"Version '{history_id}' of '{namespace}/{name}:{tag}' has no first "
                f"sample. It was saved by a version of pepdbagent that recorded "
                f"history wrongly, and cannot be opened or restored."
            ) from error

        if len(samples_list) != len(sample_dict):
            raise HistoryBrokenError(
                f"Version '{history_id}' of '{namespace}/{name}:{tag}' reaches "
                f"{len(samples_list)} of {len(sample_dict)} samples. It was saved by a "
                f"version of pepdbagent that recorded history wrongly, and cannot be "
                f"opened or restored."
            )

        ordered_samples_list = [sample["sample"] for sample in samples_list]

        if not with_id:
            for sample in ordered_samples_list:
                try:
                    del sample[PEPHUB_SAMPLE_ID_KEY]
                except KeyError:
                    pass

        if raw:
            return {
                CONFIG_KEY: project_config or project_mapping.config,
                SAMPLE_RAW_DICT_KEY: ordered_samples_list,
                SUBSAMPLE_RAW_DICT_KEY: self.get_subsamples(namespace, name, tag),
            }
        return peprs.Project.from_dict(
            pep_dictionary={
                CONFIG_KEY: project_config or project_mapping.config,
                SAMPLE_RAW_DICT_KEY: ordered_samples_list,
                SUBSAMPLE_RAW_DICT_KEY: self.get_subsamples(namespace, name, tag),
            }
        )

    @staticmethod
    def _apply_history_changes(sample_dict: dict, change: HistoryProjects) -> dict:
        """Apply a history change record to a sample dict.

        Args:
            sample_dict: Current sample dict keyed by guid.
            change: HistoryProjects entry whose sample_changes_mapping to apply.

        Returns:
            Updated sample dict.
        """
        for sample_change in change.sample_changes_mapping:
            sample_id = sample_change.guid

            if (
                sample_change.change_type == UpdateTypes.UPDATE
                and sample_id in sample_dict
            ):
                sample_dict[sample_id]["sample"] = {
                    **sample_change.sample_json,
                    PEPHUB_SAMPLE_ID_KEY: sample_id,
                }
                sample_dict[sample_id]["parent_guid"] = sample_change.parent_guid

            # A DELETE record puts the row back. So does an UPDATE record whose row is
            # already gone: versions before 0.13.2 did not record single-sample deletes,
            # so an earlier change of a row deleted that way is still on file. Putting
            # the row back is the closest the older version can get, and a chain that
            # does not add up is caught by the caller.
            elif sample_change.change_type in (UpdateTypes.UPDATE, UpdateTypes.DELETE):
                sample_dict[sample_id] = {
                    "sample": {
                        **sample_change.sample_json,
                        PEPHUB_SAMPLE_ID_KEY: sample_id,
                    },
                    "guid": sample_id,
                    "parent_guid": sample_change.parent_guid,
                }

            elif sample_change.change_type == UpdateTypes.INSERT:
                # Already gone, so there is nothing left to take away.
                sample_dict.pop(sample_id, None)

        return sample_dict

    def delete_history(
        self, namespace: str, name: str, tag: str, history_id: int | None = None
    ) -> None:
        """Delete one or all history entries for a project.

        Args:
            namespace: Project namespace.
            name: Project name.
            tag: Project tag.
            history_id: Id of the entry to delete; deletes all history if None.

        Raises:
            ProjectNotFoundError: If the project does not exist.
            HistoryNotFoundError: If the specified history entry does not exist.
        """
        with Session(self._sa_engine) as session:
            project_mapping = session.scalar(
                select(Projects).where(
                    and_(
                        Projects.namespace == namespace,
                        Projects.name == name,
                        Projects.tag == tag,
                    )
                )
            )
            if not project_mapping:
                raise ProjectNotFoundError(
                    f"No project found for supplied input: '{namespace}/{name}:{tag}'. "
                    f"Did you supply a valid namespace and project?"
                )

            if history_id is None:
                self._delete_all_history(session, project_mapping.id)
                session.commit()
                return None

            history_mapping = session.scalar(
                select(HistoryProjects).where(
                    and_(
                        HistoryProjects.project_id == project_mapping.id,
                        HistoryProjects.id == history_id,
                    )
                )
            )
            if not history_mapping:
                raise HistoryNotFoundError(
                    f"No history found for supplied input: '{namespace}/{name}:{tag}'. "
                    f"Did you supply a valid history id?"
                )

            self._merge_history_into_older(session, project_mapping.id, history_mapping)

            session.delete(history_mapping)
            session.commit()

    @staticmethod
    def _delete_all_history(session: Session, project_id: int) -> None:
        """Delete every history entry of a project.

        Args:
            session: The caller's session. The caller commits.
            project_id: Project id in the database.
        """
        session.execute(
            delete(HistoryProjects).where(HistoryProjects.project_id == project_id)
        )

    @staticmethod
    def _merge_history_into_older(
        session: Session, project_id: int, history_mapping: HistoryProjects
    ) -> None:
        """Move a history entry's changes into the entry before it.

        Going back to an entry replays every change made after it, so dropping an entry
        on its own would leave the entries before it wrong. Its changes are kept by
        folding them into the next older entry, where the older change of a row wins.

        Args:
            session: The caller's session. The caller commits.
            project_id: Project id in the database.
            history_mapping: The entry that is about to be deleted.
        """
        older_history = session.scalar(
            select(HistoryProjects)
            .where(
                and_(
                    HistoryProjects.project_id == project_id,
                    HistoryProjects.update_time < history_mapping.update_time,
                )
            )
            .order_by(HistoryProjects.update_time.desc(), HistoryProjects.id.desc())
            .limit(1)
        )
        if not older_history:
            return None

        older_changes = {
            change.guid: change for change in older_history.sample_changes_mapping
        }

        for change in history_mapping.sample_changes_mapping:
            older_change = older_changes.get(change.guid)

            if older_change is None:
                older_history.sample_changes_mapping.append(
                    HistorySamples(
                        guid=change.guid,
                        parent_guid=change.parent_guid,
                        sample_json=change.sample_json,
                        change_type=change.change_type,
                    )
                )

            elif change.change_type == UpdateTypes.DELETE:
                if older_change.change_type == UpdateTypes.INSERT:
                    # The row was added and later deleted, so the older version has no
                    # trace of it, and nothing has to be put back.
                    older_history.sample_changes_mapping.remove(older_change)
                else:
                    # The row is gone from the project, so the older entry has to bring
                    # it back, with the content the older entry holds.
                    older_change.change_type = UpdateTypes.DELETE

        return None

    def restore(
        self,
        namespace: str,
        name: str,
        tag: str,
        history_id: int,
        user: str = None,
    ) -> None:
        """Restore a project to a past history state.

        Args:
            namespace: Project namespace.
            name: Project name.
            tag: Project tag.
            history_id: Id of the history entry to restore to.
            user: User performing the restore (default: namespace).
        """

        restore_project = self.get_project_from_history(
            namespace=namespace,
            name=name,
            tag=tag,
            history_id=history_id,
            raw=True,
            with_id=True,
        )
        self.update(
            update_dict={"project": peprs.Project.from_dict(restore_project)},
            namespace=namespace,
            name=name,
            tag=tag,
            user=user or namespace,
        )

    def clean_history(self, days: int = 90) -> None:
        """Delete history entries older than a given number of days.

        Args:
            days: Retain history newer than this many days (default: 90).
        """

        with Session(self._sa_engine) as session:
            session.execute(
                delete(HistoryProjects).where(
                    HistoryProjects.update_time
                    < (
                        datetime.datetime.now(datetime.timezone.utc)
                        - datetime.timedelta(days=days)
                    )
                )
            )
            session.commit()
            _LOGGER.info("History was cleaned successfully!")
