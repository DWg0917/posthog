"""Run inside an isolated lab web container, using its installed PersonHog client."""

import os
import sys
import json
from uuid import UUID

import grpc
from personhog.service.v1.service_pb2_grpc import PersonHogServiceStub
from personhog.types.v1 import common_pb2, person_pb2


def probe(team: int, run: UUID, value: UUID, write: bool) -> None:
    with grpc.insecure_channel(os.environ["PERSONHOG_LIFECYCLE_ADDR"]) as channel:
        client = PersonHogServiceStub(channel)
        found = client.GetPersonByDistinctId(
            person_pb2.GetPersonByDistinctIdRequest(team_id=team, distinct_id=f"pilot-{run}"), timeout=8
        )
        if not found.HasField("person"):
            sys.stdout.write("null")
            return
        person_id = found.person.id
        metadata = [("x-team-id", str(team)), ("x-person-id", str(person_id)), ("x-read-consistency", "strong")]
        written_version = None
        if write:
            result = client.UpdatePersonProperties(
                person_pb2.UpdatePersonPropertiesRequest(
                    team_id=team,
                    person_id=person_id,
                    event_name="$set",
                    set_properties=json.dumps({"private_probe": str(value)}).encode(),
                ),
                timeout=15,
                metadata=metadata,
            )
            if not result.updated or not result.HasField("person"):
                raise RuntimeError("The synthetic person was not updated.")
            written_version = result.person.version
        read = client.GetPerson(
            person_pb2.GetPersonRequest(
                team_id=team,
                person_id=person_id,
                read_options=common_pb2.ReadOptions(consistency=common_pb2.CONSISTENCY_LEVEL_STRONG),
            ),
            timeout=15,
            metadata=metadata,
        )
        if not read.HasField("person") or read.person.id != person_id:
            raise RuntimeError("The leader did not return the synthetic person.")
        if json.loads(read.person.properties).get("private_probe") != str(value):
            raise RuntimeError("The strongly consistent read returned a different value.")
        if written_version is not None and written_version != read.person.version:
            raise RuntimeError("The strongly consistent read returned a different version.")
        json.dump({"person": person_id, "version": read.person.version}, sys.stdout)


if __name__ == "__main__":
    probe(int(sys.argv[1]), UUID(sys.argv[2]), UUID(sys.argv[3]), sys.argv[4] == "write")
