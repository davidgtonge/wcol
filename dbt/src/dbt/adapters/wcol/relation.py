from dataclasses import dataclass, field
from typing import Optional

from dbt.adapters.base import BaseRelation
from dbt.adapters.contracts.relation import Policy, RelationType

from dbt.adapters.wcol import refs


@dataclass(frozen=True, eq=False, repr=False)
class WcolRelation(BaseRelation):
    include_policy: Policy = field(default_factory=lambda: Policy(database=False))
    # A source's location, as `refs.encode` writes it. Any other relation is a model.
    source_at: Optional[str] = None

    @classmethod
    def create_from(cls, quoting, relation_config, **kwargs):
        if getattr(relation_config, "resource_type", None) == "source":
            meta = {**relation_config.meta, **relation_config.config.meta}
            location = refs.source_location(meta.get("wcol"), relation_config.schema, relation_config.identifier)
            kwargs["source_at"] = refs.encode(location)
        return super().create_from(quoting, relation_config, **kwargs)

    def render(self) -> str:
        schema, identifier = self.path.schema, self.path.identifier
        # A CTE of an ephemeral model, or a schema alone, is not a table of a job.
        if self.type == RelationType.CTE or not (schema and identifier and self.include_policy.identifier):
            return super().render()
        location = refs.decode(self.source_at) if self.source_at else refs.Model(schema, identifier)
        return refs.render(schema, identifier, location)
