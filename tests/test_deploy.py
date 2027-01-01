"""
Deploying: reading a spec, the template it makes, naming zips by their contents, the
change-set flow, deleting and listing, against stubbed AWS clients.
"""

import base64
import dataclasses
import importlib.metadata
import json
import zipfile
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import boto3
import click
import pytest
from botocore.exceptions import ClientError  # type: ignore[import-untyped]
from botocore.stub import ANY, Stubber  # type: ignore[import-untyped]
from click.testing import CliRunner

import map_lambda
import map_lambda.deploy
from map_lambda.deploy import aws, build, cli, release, spec, template
from map_lambda.deploy.aws import DeployError
from map_lambda.deploy.spec import SpecError

NOW = datetime(2026, 11, 5, 12, 0, tzinfo=UTC)

TOKEN = "token"

REGISTRY = "123456789012.dkr.ecr.eu-west-1.amazonaws.com"

REPOSITORY = "map-lambda-deploy/proj"

IMAGE_TAG = "work-0123456789abcdef"


def _spec(**functions: Any) -> spec.Spec:
    return spec.parse(
        {"project": "proj", "functions": functions or {"work": {"memory": 1024}}}, base=Path()
    )


class Terminal:
    """
    Answers the deploy's question with `answer`, and gives what it said on stderr as lines,
    the question and each step of a progress bar included.
    """

    def __init__(self, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch):
        self.answer = True
        self._capsys = capsys
        monkeypatch.setattr(click, "confirm", self._confirm)
        monkeypatch.setattr(click, "progressbar", self._progressbar)

    def _confirm(self, question: str, **_: Any) -> bool:
        click.echo(question, err=True)
        return self.answer

    @contextmanager
    def _progressbar(self, *, length: int, label: str, **_: Any) -> Iterator[Any]:
        bar = SimpleNamespace(pos=0)

        def update(steps: int) -> None:
            if steps:
                bar.pos += steps
                click.echo(f"{label} {bar.pos}/{length}", err=True)

        bar.update = update
        yield bar

    def lines(self) -> list[str]:
        return self._capsys.readouterr().err.splitlines()


@pytest.fixture
def term(capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch) -> Terminal:
    return Terminal(capsys, monkeypatch)


def test_the_echo_spec_deploys_the_dispatcher_and_echo_from_this_repo():
    echo = spec.load(cli.ECHO_SPEC)

    assert echo.project == "map-lambda"
    assert echo.binaries == {"dispatcher": "map-lambda-dispatcher", "echo": "echo"}
    assert echo.workspace == (Path(__file__).parents[1] / "rust").resolve()


def test_the_project_defaults_to_the_distribution_name():
    raw = {"functions": {"w": {"memory": 1024}}}

    assert spec.parse(raw, base=Path(), distribution="My_Tool.lambda").project == "my-tool-lambda"
    assert spec.parse({**raw, "project": "p"}, base=Path(), distribution="d").project == "p"


def test_a_spec_in_an_installed_package_takes_the_distribution_s_name(tmp_path):
    assert spec.distribution_of(cli.ECHO_SPEC) == "map-lambda"
    assert map_lambda.deploy.project(cli.ECHO_SPEC) == "map-lambda"
    assert spec.distribution_of(tmp_path / "deploy.toml") is None


def test_the_deploy_names_functions_as_a_session_calls_them():
    project = _spec(work={"memory": [1024, 3538]})
    session = map_lambda.Session(project="proj")
    (work,) = project.functions

    assert [name for name, _ in work.deployed("proj")] == [
        session.function_name("work"),
        session.function_name("work", memory=1024),
        session.function_name("work", memory=3538),
    ]
    (dispatcher,) = project.dispatchers
    assert dispatcher.deployed("proj") == [(session.function_name(map_lambda.DISPATCHER), 3538)]


def test_a_function_defaults_its_package_and_binary_to_its_name():
    (work,) = _spec(work={"memory": 1024}).functions

    assert (work.package, work.binary, work.memory, work.timeout) == ("work", "work", 1024, 900)


def test_the_dispatcher_defaults_to_a_crate_called_dispatcher():
    (dispatcher,) = _spec().dispatchers

    assert (dispatcher.package, dispatcher.binary) == ("dispatcher", "dispatcher")
    assert dispatcher.memory == 3538


def _with_combiners(**combiners: Any) -> spec.Spec:
    return spec.parse(
        {
            "project": "proj",
            "dispatcher": {"memory": 2048, "timeout": 300},
            "functions": {"work": {"memory": 1024}},
            "combiners": combiners,
        },
        base=Path(),
    )


def test_a_combiner_deploys_a_dispatcher_named_as_a_combining_call_invokes_it():
    (combiner,) = _with_combiners(sum={}).combiners

    assert combiner.deployed("proj") == [("proj-dispatcher-sum", 2048)]
    assert (combiner.package, combiner.binary, combiner.timeout) == (
        "dispatcher-sum",
        "dispatcher-sum",
        300,
    )


def test_a_spec_with_combiners_deploys_the_regular_dispatcher_too():
    raw = {"project": "proj", "functions": {"work": {"memory": 1024}}, "combiners": {"sum": {}}}
    functions = {
        r["Properties"]["FunctionName"]: r["Properties"]["MemorySize"]
        for r in template.template(spec.parse(raw, base=Path()), [])["Resources"].values()
        if r["Type"] == "AWS::Lambda::Function"
    }

    assert functions == {"proj-dispatcher": 3538, "proj-dispatcher-sum": 3538, "proj-work": 1024}


def test_a_combiner_s_package_binary_memory_and_timeout_can_be_set():
    table = {"package": "my-sum", "binary": "sum", "memory": 1024, "timeout": 60}
    (combiner,) = _with_combiners(sum=table).combiners

    assert (combiner.package, combiner.binary, combiner.memory, combiner.timeout) == (
        "my-sum",
        "sum",
        1024,
        60,
    )
    assert _with_combiners(sum=table).binaries["sum"] == "my-sum"


def test_a_list_of_sizes_adds_a_suffixed_name_for_each_to_the_plain_default():
    one, several = _spec(one={"memory": 1024}, several={"memory": [1024, 2048]}).functions

    assert one.deployed("proj") == [("proj-one", 1024)]
    assert several.deployed("proj") == [
        ("proj-several", 1024),
        ("proj-several-1024", 1024),
        ("proj-several-2048", 2048),
    ]


W = {"w": {"memory": 512}}


@pytest.mark.parametrize(
    ("raw", "message"),
    [
        ({"functions": {"w": {"memory": 1024}}}, "outside an installed package"),
        ({"project": "Proj", "functions": {"w": {"memory": 1024}}}, "lowercase"),
        ({"project": "p"}, "no functions"),
        ({"project": "p", "functions": {"w": {}}}, "memory is required"),
        ({"project": "p", "functions": {"w": {"memory": 64}}}, "128 to 10240"),
        ({"project": "p", "functions": {"w": {"memory": [512, 512]}}}, "twice"),
        ({"project": "p", "functions": {"w": {"memory": 512, "timeout": 901}}}, "1 to 900"),
        ({"project": "p", "functions": {"w": {"memory": 512, "memroy": 1}}}, "unknown memroy"),
        ({"project": "p", "functions": {"dispatcher": {"memory": 512}}}, "can't be called"),
        ({"project": "p", "functions": {"w": {"memory": 512}}, "extra": 1}, "unknown extra"),
        (
            {
                "project": "p",
                "functions": {
                    "w": {"memory": 512, "bucket_access": [{"action": "s3:*", "resource": "*"}]}
                },
            },
            "{bucket}",
        ),
        ({"project": "p" * 60, "functions": {"w": {"memory": 512}}}, "64 characters"),
        ({"project": "p", "dispatcher": {"memory": [512, 1024]}, "functions": W}, "one memory"),
        (
            {"project": "p", "functions": W, "combiners": {"s": {"memory": [512, 1024]}}},
            "combiners.s: a dispatcher takes one memory size",
        ),
        (
            {
                "project": "p",
                "functions": W,
                "combiners": {"s": {"bucket_access": [{"action": "s3:*", "resource": "{bucket}"}]}},
            },
            "can't have bucket_access",
        ),
        ({"project": "p", "functions": W, "combiners": {"S": {}}}, "combiners.S: names"),
        ({"project": "p", "functions": W, "combiners": {"s": {"memroy": 1}}}, "unknown memroy"),
        ({"project": "p" * 50, "functions": W, "combiners": {"s" * 4: {}}}, "64 characters"),
        (
            {"project": "p", "functions": {"w": {"memory": 512, "architecture": "x86_64"}}},
            "only a function with a dockerfile can be x86_64",
        ),
        (
            {"project": "p", "functions": {"w": {"memory": 512, "dockerfile": "D", "binary": "b"}}},
            "binary isn't used with a dockerfile",
        ),
        (
            {"project": "p", "functions": W, "dispatcher": {"dockerfile": "D"}},
            "can't be a container image",
        ),
    ],
)
def test_a_spec_that_cant_be_deployed_says_what_to_change(raw, message):
    with pytest.raises(SpecError, match=message.replace("{", r"\{")):
        spec.parse(raw, base=Path())


def test_the_template_has_a_function_and_log_group_per_deployed_name():
    stack = template.template(_spec(work={"memory": [1024, 2048]}), [])
    resources = stack["Resources"]
    functions = {
        r["Properties"]["FunctionName"]: r["Properties"]["MemorySize"]
        for r in resources.values()
        if r["Type"] == "AWS::Lambda::Function"
    }

    assert functions == {
        "proj-dispatcher": 3538,
        "proj-work": 1024,
        "proj-work-1024": 1024,
        "proj-work-2048": 2048,
    }
    assert (
        resources["Work2048LogGroup"]["Properties"]["LogGroupName"] == "/aws/lambda/proj-work-2048"
    )
    assert resources["Work2048Function"]["DependsOn"] == "Work2048LogGroup"
    assert resources["WorkFunction"]["Properties"]["Code"]["S3Key"] == {"Ref": "WorkCodeKey"}
    assert set(stack["Parameters"]) == {"CodeBucket", "DispatcherCodeKey", "WorkCodeKey"}


def test_a_function_with_a_dockerfile_is_deployed_from_its_image_alone():
    work = {"memory": 1024, "dockerfile": "Dockerfile", "architecture": "x86_64"}
    stack = template.template(_spec(work=work), [])
    function = stack["Resources"]["WorkFunction"]["Properties"]

    assert function["PackageType"] == "Image"
    assert function["Code"] == {"ImageUri": {"Ref": "WorkImageUri"}}
    assert function["Architectures"] == ["x86_64"]
    # Lambda refuses these for an image.
    assert not {"Runtime", "Handler"} & function.keys()
    assert set(stack["Parameters"]) == {"CodeBucket", "DispatcherCodeKey", "WorkImageUri"}


def test_the_dispatcher_may_invoke_every_worker_and_nothing_else():
    resources = template.template(_spec(a={"memory": 512}, b={"memory": [512, 1024]}), [])[
        "Resources"
    ]
    (policy,) = resources["DispatcherRole"]["Properties"]["Policies"]
    (statement,) = policy["PolicyDocument"]["Statement"]

    assert statement["Resource"] == [
        {"Fn::GetAtt": [name, "Arn"]}
        for name in ("AFunction", "BFunction", "B512Function", "B1024Function")
    ]


def test_a_combiner_is_deployed_with_the_dispatcher_s_role_and_its_own_code():
    stack = template.template(_with_combiners(sum={}), [])
    resources = stack["Resources"]
    function = resources["DispatcherSumFunction"]["Properties"]

    assert function["FunctionName"] == "proj-dispatcher-sum"
    assert (function["MemorySize"], function["Timeout"]) == (2048, 300)
    assert function["Role"] == {"Fn::GetAtt": ["DispatcherRole", "Arn"]}
    assert function["Code"]["S3Key"] == {"Ref": "DispatcherSumCodeKey"}
    assert resources["DispatcherSumLogGroup"]["Properties"]["LogGroupName"] == (
        "/aws/lambda/proj-dispatcher-sum"
    )
    assert "DispatcherSumCodeKey" in stack["Parameters"]


def test_a_worker_with_a_combining_dispatcher_s_name_is_refused():
    raw = {
        "project": "proj",
        "functions": {"dispatcher-sum": {"memory": 512}},
        "combiners": {"sum": {}},
    }

    with pytest.raises(SpecError, match="clashes"):
        template.template(spec.parse(raw, base=Path()), [])


def test_bucket_access_is_granted_on_each_allowed_bucket_and_only_then():
    access = [{"action": ["s3:GetObject"], "resource": "arn:aws:s3:::{bucket}/*"}]
    project = _spec(work={"memory": 512, "bucket_access": access})

    without = template.template(project, [])["Resources"]["WorkRole"]["Properties"]
    with_two = template.template(project, ["b2", "b1"])["Resources"]["WorkRole"]["Properties"]

    assert "Policies" not in without
    (policy,) = with_two["Policies"]
    assert policy["PolicyDocument"]["Statement"] == [
        {
            "Effect": "Allow",
            "Action": ["s3:GetObject"],
            "Resource": ["arn:aws:s3:::b1/*", "arn:aws:s3:::b2/*"],
        }
    ]


def test_the_allowed_buckets_are_kept_in_the_stack_for_the_next_deploy():
    outputs = template.template(_spec(), ["b2", "b1"])["Outputs"]
    stack = aws.Stack("UPDATE_COMPLETE", {k: v["Value"] for k, v in outputs.items()})

    assert stack.buckets == ["b1", "b2"]


def test_names_that_make_the_same_resource_names_are_refused():
    with pytest.raises(SpecError, match="clashes"):
        template.template(_spec(**{"a-b1": {"memory": 512}, "a-b-1": {"memory": 512}}), [])


def _zip(path: Path, contents: bytes, date: tuple[int, int, int, int, int, int]) -> Path:
    with zipfile.ZipFile(path, "w") as archive:
        archive.writestr(zipfile.ZipInfo("bootstrap", date_time=date), contents)
    return path


def test_a_rebuilt_zip_of_the_same_binary_keeps_its_key(tmp_path):
    first = _zip(tmp_path / "a.zip", b"binary", (2026, 1, 1, 0, 0, 0))
    rebuilt = _zip(tmp_path / "b.zip", b"binary", (2026, 6, 1, 12, 0, 0))
    changed = _zip(tmp_path / "c.zip", b"changed", (2026, 1, 1, 0, 0, 0))

    assert build.code_key("proj", "work", first) == build.code_key("proj", "work", rebuilt)
    assert build.code_key("proj", "work", first) != build.code_key("proj", "work", changed)
    assert build.code_key("proj", "work", first).startswith("proj/work-")


class Captured:
    """Matches any parameter value, keeping it for the test to inspect."""

    value: Any = None

    def __eq__(self, other: object) -> bool:
        self.value = other
        return True


class Stubbed:
    """
    CloudFormation, S3 and ECR clients answering from a queue of expected calls. Stubber checks
    each call's parameters, and each queued response, against the services' API models.
    """

    account = "123456789012"
    region = "eu-west-1"

    def __init__(self) -> None:
        session = boto3.Session(
            aws_access_key_id="key", aws_secret_access_key="secret", region_name=self.region
        )
        self.cfn = session.client("cloudformation")
        self.s3 = session.client("s3")
        self.ecr = session.client("ecr")
        self.cfn_stub = Stubber(self.cfn)
        self.ecr_stub = Stubber(self.ecr)
        self.s3_stub = Stubber(self.s3)
        self.bucket = aws.code_bucket(self.account, self.region)
        self.template = Captured()
        self.put: list[dict[str, Any]] = []
        self.s3.meta.events.register(
            "provide-client-params.s3.PutObject", lambda params, **_: self.put.append(params)
        )

    def no_stack(self) -> None:
        self.cfn_stub.add_client_error(
            "describe_stacks",
            "ValidationError",
            "Stack with id proj does not exist",
            400,
            expected_params={"StackName": "proj"},
        )

    def stack(self, status: str, buckets: list[str] | None = None, name: str = "proj") -> None:
        outputs = [] if buckets is None else [_buckets_output(buckets)]
        stack = {
            "StackName": "proj",
            "StackId": "id",
            "CreationTime": NOW,
            "StackStatus": status,
            "Outputs": outputs,
        }
        self.cfn_stub.add_response("describe_stacks", {"Stacks": [stack]}, {"StackName": name})

    def change_set(self, kind: str, parameters: Any = ANY) -> None:
        self.cfn_stub.add_response(
            "create_change_set",
            {"Id": "change-set", "StackId": "id"},
            {
                "StackName": "proj",
                "ChangeSetName": ANY,
                "ChangeSetType": kind,
                "TemplateBody": self.template,
                "Parameters": parameters,
                "Capabilities": ["CAPABILITY_IAM"],
                "Tags": [{"Key": "map-lambda:project", "Value": "proj"}],
            },
        )

    def described_change_set(self, status: str = "CREATE_COMPLETE", reason: str = "") -> None:
        change = {
            "Type": "Resource",
            "ResourceChange": {
                "Action": "Add",
                "LogicalResourceId": "WorkFunction",
                "ResourceType": "AWS::Lambda::Function",
            },
        }
        response: dict[str, Any] = {"Status": status}
        if reason:
            response["StatusReason"] = reason
        else:
            response["Changes"] = [change]
        self.cfn_stub.add_response(
            "describe_change_set", response, {"StackName": "proj", "ChangeSetName": ANY}
        )

    def delete_change_set(self) -> None:
        self.cfn_stub.add_response(
            "delete_change_set", {}, {"StackName": "proj", "ChangeSetName": ANY}
        )

    def delete_empty_stack(self) -> None:
        self.cfn_stub.add_response("delete_stack", {}, {"StackName": "proj"})

    def execute(self) -> None:
        self.cfn_stub.add_response(
            "execute_change_set",
            {},
            {"StackName": "proj", "ChangeSetName": ANY, "ClientRequestToken": TOKEN},
        )

    def events(self, status: str, name: str = "proj") -> None:
        def event(event_id: str, token: str, logical_id: str, status: str, reason: str) -> Any:
            return {
                "StackId": "id",
                "EventId": event_id,
                "StackName": "proj",
                "Timestamp": NOW,
                "ClientRequestToken": token,
                "LogicalResourceId": logical_id,
                "ResourceType": "AWS::Lambda::Function",
                "ResourceStatus": status,
                "ResourceStatusReason": reason,
            }

        events = [
            event("2", TOKEN, "WorkFunction", status, "role not ready"),
            event("1", "an earlier operation", "Old", "CREATE_FAILED", "an old failure"),
        ]
        self.cfn_stub.add_response(
            "describe_stack_events", {"StackEvents": events}, {"StackName": name}
        )

    def settles(self, status: str, resource_status: str = "CREATE_COMPLETE") -> None:
        self.stack(status)
        self.events(resource_status)

    def delete_stack(self) -> None:
        self.stack("CREATE_COMPLETE")
        resource = {
            "LogicalResourceId": "WorkFunction",
            "ResourceType": "AWS::Lambda::Function",
            "Timestamp": NOW,
            "ResourceStatus": "CREATE_COMPLETE",
        }
        self.cfn_stub.add_response(
            "describe_stack_resources", {"StackResources": [resource]}, {"StackName": "proj"}
        )
        self.cfn_stub.add_response(
            "delete_stack", {}, {"StackName": "proj", "ClientRequestToken": TOKEN}
        )
        self.stack("DELETE_COMPLETE", name="id")
        self.events("DELETE_COMPLETE", name="id")

    def stack_resources(self) -> None:
        def summary(kind: str, name: str) -> Any:
            return {
                "LogicalResourceId": "L",
                "PhysicalResourceId": name,
                "ResourceType": kind,
                "LastUpdatedTimestamp": NOW,
                "ResourceStatus": "CREATE_COMPLETE",
            }

        self.cfn_stub.add_response(
            "list_stack_resources",
            {
                "StackResourceSummaries": [
                    summary("AWS::Lambda::Function", "proj-work"),
                    summary("AWS::IAM::Role", "proj-WorkRole-X"),
                ],
                "NextToken": "2",
            },
            {"StackName": "proj"},
        )
        self.cfn_stub.add_response(
            "list_stack_resources",
            {"StackResourceSummaries": [summary("AWS::Lambda::Function", "proj-dispatcher")]},
            {"StackName": "proj", "NextToken": "2"},
        )

    def code_bucket(self, exists: bool) -> None:
        if exists:
            self.s3_stub.add_response("head_bucket", {}, self.owned())
        else:
            self.s3_stub.add_client_error(
                "head_bucket", "404", "Not Found", 404, expected_params=self.owned()
            )

    def owned(self, **params: Any) -> dict[str, Any]:
        """S3 parameters for the code bucket, which every request must say is this account's."""
        return {"Bucket": self.bucket, **params, "ExpectedBucketOwner": self.account}

    def zip_exists(self, key: str) -> None:
        self.s3_stub.add_response("head_object", {}, self.owned(Key=key))

    def create_bucket(self) -> None:
        self.s3_stub.add_response(
            "create_bucket",
            {},
            {
                "Bucket": self.bucket,
                "CreateBucketConfiguration": {"LocationConstraint": self.region},
            },
        )

    def upload(self) -> None:
        # The transfer manager adds checksum parameters of its own choosing, so `put`
        # keeps what was sent instead.
        self.s3_stub.add_response("put_object", {}, None)

    def zips(self, keys: list[str]) -> None:
        self.s3_stub.add_response(
            "list_objects_v2",
            {"Contents": [{"Key": key} for key in keys]},
            self.owned(Prefix="proj/"),
        )

    def delete_zips(self, keys: list[str]) -> None:
        self.s3_stub.add_response(
            "delete_objects",
            {},
            self.owned(Delete={"Objects": [{"Key": key} for key in keys], "Quiet": True}),
        )

    def login(self) -> None:
        login = {
            "authorizationToken": base64.b64encode(b"AWS:password").decode(),
            "proxyEndpoint": f"https://{REGISTRY}",
        }
        self.ecr_stub.add_response("get_authorization_token", {"authorizationData": [login]}, {})

    def images(self, tags: list[str] | None) -> None:
        params = {"repositoryName": REPOSITORY, "filter": {"tagStatus": "TAGGED"}}
        if tags is None:
            self.ecr_stub.add_client_error(
                "list_images", "RepositoryNotFoundException", expected_params=params
            )
        else:
            found = {"imageIds": [{"imageTag": tag} for tag in tags]}
            self.ecr_stub.add_response("list_images", found, params)

    def create_repository(self) -> None:
        params = {
            "repositoryName": REPOSITORY,
            "tags": [{"Key": "map-lambda:project", "Value": "proj"}],
        }
        self.ecr_stub.add_response("create_repository", {}, params)

    def delete_repository(self) -> None:
        params = {"repositoryName": REPOSITORY, "force": True}
        self.ecr_stub.add_response("delete_repository", {}, params)

    def delete_bucket(self, left: list[str] = []) -> None:  # noqa: B006
        if not left:
            self.s3_stub.add_response("delete_bucket", {}, self.owned())
            return
        self.s3_stub.add_client_error(
            "delete_bucket",
            "BucketNotEmpty",
            "The bucket you tried to delete is not empty",
            409,
            expected_params=self.owned(),
        )
        self.s3_stub.add_response(
            "list_objects_v2",
            {"CommonPrefixes": [{"Prefix": prefix} for prefix in left]},
            self.owned(Delimiter="/"),
        )


def _buckets_output(buckets: list[str]) -> dict[str, str]:
    return {"OutputKey": template.OUTPUT_BUCKETS, "OutputValue": json.dumps(buckets)}


@pytest.fixture
def stubbed(monkeypatch: pytest.MonkeyPatch) -> Iterator[Stubbed]:
    clients = Stubbed()
    monkeypatch.setattr(aws, "uuid", SimpleNamespace(uuid4=lambda: TOKEN))
    monkeypatch.setattr(aws, "POLL_SECONDS", 0)
    monkeypatch.setattr(cli, "_Clients", lambda *_: clients)
    with clients.cfn_stub, clients.s3_stub, clients.ecr_stub:
        yield clients
        clients.cfn_stub.assert_no_pending_responses()
        clients.s3_stub.assert_no_pending_responses()
        clients.ecr_stub.assert_no_pending_responses()


def _apply(stubbed: Stubbed, **kwargs: Any) -> bool:
    stack = template.template(_spec(), [])
    return aws.apply(stubbed.cfn, "proj", stack, [], sleep=lambda _: None, **kwargs)


def _first_deploy(stubbed: Stubbed) -> None:
    stubbed.no_stack()
    stubbed.change_set("CREATE", parameters=[])
    stubbed.described_change_set()


def test_a_first_deploy_shows_the_changes_then_creates_the_stack(stubbed, term):
    _first_deploy(stubbed)
    stubbed.execute()
    stubbed.settles("CREATE_COMPLETE")

    assert _apply(stubbed)

    said = term.lines()
    assert "    Add      WorkFunction (AWS::Lambda::Function)" in said
    assert said[-1].startswith("Creating stack proj: CREATE_COMPLETE in ")


def test_everything_is_shown_and_asked_about_once_before_anything_is_done(stubbed, term):
    _first_deploy(stubbed)
    stubbed.execute()
    stubbed.settles("CREATE_COMPLETE")

    _apply(stubbed, before=["Upload a.zip"], prepare=lambda: click.echo("prepared", err=True))

    said = term.lines()
    asked = said.index("Continue?")
    assert said.index("  Upload a.zip") < said.index("  Create stack proj:") < asked
    assert said.index("prepared") == asked + 1


def test_yes_does_it_without_asking(stubbed, term):
    _first_deploy(stubbed)
    stubbed.execute()
    stubbed.settles("CREATE_COMPLETE")

    assert _apply(stubbed, yes=True)

    assert "Continue?" not in term.lines()


def test_declining_a_first_deploy_does_nothing_and_leaves_no_empty_stack(stubbed, term):
    _first_deploy(stubbed)
    stubbed.delete_change_set()
    stubbed.delete_empty_stack()
    prepared: list[bool] = []
    term.answer = False

    assert not _apply(stubbed, prepare=lambda: prepared.append(True))

    assert prepared == []


def test_a_dry_run_shows_the_changes_then_stops_without_asking(stubbed, term):
    _first_deploy(stubbed)
    stubbed.delete_change_set()
    stubbed.delete_empty_stack()
    prepared: list[bool] = []

    assert not _apply(
        stubbed, before=["Upload a.zip"], prepare=lambda: prepared.append(True), dry_run=True
    )

    assert prepared == []
    assert term.lines()[-3:] == [
        "  Create stack proj:",
        "    Add      WorkFunction (AWS::Lambda::Function)",
        "Dry run: nothing was changed",
    ]


def test_a_dry_run_of_an_update_leaves_the_stack_alone(stubbed, term):
    stubbed.stack("CREATE_COMPLETE")
    stubbed.change_set("UPDATE", parameters=[])
    stubbed.described_change_set()
    stubbed.delete_change_set()

    assert not _apply(stubbed, dry_run=True)

    assert term.lines()[-1] == "Dry run: nothing was changed"


def test_progress_is_a_bar_of_the_resources_done(stubbed, term):
    _first_deploy(stubbed)
    stubbed.execute()
    stubbed.settles("CREATE_IN_PROGRESS")
    stubbed.settles("CREATE_COMPLETE")

    _apply(stubbed)

    said = term.lines()
    assert said.count("Creating stack proj 1/1") == 1
    assert not any("an old failure" in line for line in said), "an event from another operation"


def test_planning_says_when_it_is_done(stubbed, term):
    stubbed.no_stack()
    stubbed.change_set("CREATE", parameters=[])
    stubbed.described_change_set("CREATE_IN_PROGRESS")
    stubbed.described_change_set()
    stubbed.delete_change_set()
    stubbed.delete_empty_stack()
    term.answer = False

    _apply(stubbed)

    assert term.lines()[0] == "Planning the changes to proj ... done in 0s"


def test_planning_that_fails_finishes_its_line(stubbed, term):
    stubbed.no_stack()
    stubbed.cfn_stub.add_client_error("create_change_set", "ValidationError", "bad template")

    with pytest.raises(ClientError):
        _apply(stubbed)

    assert term.lines() == ["Planning the changes to proj ... failed"]


def test_changes_and_outcomes_are_coloured(stubbed, term):
    stubbed.stack("UPDATE_COMPLETE")
    stubbed.change_set("UPDATE", parameters=[])
    stubbed.described_change_set()
    stubbed.execute()
    stubbed.settles("UPDATE_ROLLBACK_COMPLETE", resource_status="UPDATE_FAILED")

    with CliRunner().isolation(color=True) as (_, stderr, _), pytest.raises(DeployError):
        _apply(stubbed)

    said = stderr.getvalue().decode().splitlines()
    green_add = click.style("Add      WorkFunction (AWS::Lambda::Function)", fg="green")
    assert f"    {green_add}" in said
    assert f"  {click.style('WorkFunction: role not ready', fg='red')}" in said
    red = click.style("", fg="red", reset=False)
    assert said[-1].startswith(f"{red}Updating stack proj: UPDATE_ROLLBACK_COMPLETE in ")


def test_a_deploy_with_nothing_to_change_says_so_and_stops(stubbed, term):
    stubbed.stack("UPDATE_COMPLETE")
    stubbed.change_set("UPDATE", parameters=[])
    stubbed.described_change_set(
        "FAILED", reason="The submitted information didn't contain changes."
    )
    stubbed.delete_change_set()

    assert not _apply(stubbed)

    assert term.lines()[-1] == "proj is up to date"


def test_a_failed_deploy_raises_and_shows_why(stubbed, term):
    stubbed.stack("UPDATE_COMPLETE")
    stubbed.change_set("UPDATE", parameters=[])
    stubbed.described_change_set()
    stubbed.execute()
    stubbed.settles("UPDATE_ROLLBACK_COMPLETE", resource_status="UPDATE_FAILED")

    with pytest.raises(DeployError, match="UPDATE_ROLLBACK_COMPLETE"):
        _apply(stubbed)

    assert "  WorkFunction: role not ready" in term.lines()


def test_a_stack_left_by_a_failed_create_is_deleted_before_trying_again(stubbed, term):
    stubbed.stack("ROLLBACK_COMPLETE")
    stubbed.delete_stack()
    stubbed.change_set("CREATE", parameters=[])
    stubbed.described_change_set()
    stubbed.execute()
    stubbed.settles("CREATE_COMPLETE")

    assert _apply(stubbed)


def test_a_busy_stack_is_left_alone(stubbed):
    stubbed.stack("UPDATE_IN_PROGRESS")

    with pytest.raises(DeployError, match="busy"):
        _apply(stubbed)


def _zips(tmp_path: Path) -> dict[str, Path]:
    return {
        binary: _zip(tmp_path / f"{binary}.zip", binary.encode(), (2026, 1, 1, 0, 0, 0))
        for binary in ("work", "dispatcher")
    }


def _deploy(
    monkeypatch: pytest.MonkeyPatch,
    term: Terminal,
    zips: dict[str, Path],
    allow: list[str],
    dry_run: bool = False,
) -> list[str]:
    monkeypatch.setattr(build, "build", lambda *_: zips)
    cli._deploy(_spec(), None, from_source=True, allow=allow, dry_run=dry_run)
    return term.lines()


def _parameters(stubbed: Stubbed, zips: dict[str, Path]) -> list[dict[str, str]]:
    return [{"ParameterKey": template.BUCKET_PARAMETER, "ParameterValue": stubbed.bucket}] + [
        {
            "ParameterKey": template.code_parameter(binary),
            "ParameterValue": build.code_key("proj", binary, path),
        }
        for binary, path in zips.items()
    ]


def _allowed(stubbed: Stubbed) -> list[str]:
    outputs = json.loads(stubbed.template.value)["Outputs"]
    return json.loads(outputs[template.OUTPUT_BUCKETS]["Value"])


def test_a_first_deploy_makes_the_bucket_uploads_and_allows_buckets(
    stubbed, term, monkeypatch, tmp_path
):
    zips = _zips(tmp_path)
    stubbed.code_bucket(exists=False)
    stubbed.no_stack()
    stubbed.no_stack()
    stubbed.change_set("CREATE", parameters=_parameters(stubbed, zips))
    stubbed.described_change_set()
    stubbed.create_bucket()
    stubbed.upload()
    stubbed.upload()
    stubbed.execute()
    stubbed.settles("CREATE_COMPLETE")

    said = _deploy(monkeypatch, term, zips, ["b", "a"])

    assert _allowed(stubbed) == ["a", "b"]
    assert "  Allow the workers to use a" in said
    assert f"Creating bucket {stubbed.bucket} ... done in 0s" in said
    uploaded = [line for line in said if line.startswith("Uploading proj/")]
    assert len(uploaded) == 2
    assert [put["ExpectedBucketOwner"] for put in stubbed.put] == [stubbed.account] * 2
    assert all(line.endswith(" MB) ... done in 0s") for line in uploaded)
    assert said[-1] == "Ready"


def test_a_deploy_keeps_the_buckets_already_allowed_and_the_zips_already_uploaded(
    stubbed, term, monkeypatch, tmp_path
):
    zips = _zips(tmp_path)
    stubbed.code_bucket(exists=True)
    for binary, path in zips.items():
        stubbed.zip_exists(build.code_key("proj", binary, path))
    stubbed.stack("CREATE_COMPLETE", buckets=["a"])
    stubbed.stack("CREATE_COMPLETE", buckets=["a"])
    stubbed.change_set("UPDATE", parameters=_parameters(stubbed, zips))
    stubbed.described_change_set()
    stubbed.execute()
    stubbed.settles("UPDATE_COMPLETE")

    said = _deploy(monkeypatch, term, zips, ["b"])

    assert _allowed(stubbed) == ["a", "b"]
    assert "  Allow the workers to use b" in said
    assert "  Allow the workers to use a" not in said
    assert not any(line.startswith("  Upload") for line in said)


def test_a_deploy_refuses_a_code_bucket_another_account_owns(stubbed, term, monkeypatch, tmp_path):
    """Its name is guessable, so another account could make it first and hold a zip."""
    stubbed.s3_stub.add_client_error(
        "head_bucket", "403", "Forbidden", 403, expected_params=stubbed.owned()
    )

    with pytest.raises(aws.DeployError, match="belongs to another account"):
        _deploy(monkeypatch, term, _zips(tmp_path), [])
    assert stubbed.put == []


def test_a_dry_run_deploy_makes_no_bucket_and_uploads_nothing(stubbed, term, monkeypatch, tmp_path):
    zips = _zips(tmp_path)
    stubbed.code_bucket(exists=False)
    stubbed.no_stack()
    stubbed.no_stack()
    stubbed.change_set("CREATE", parameters=_parameters(stubbed, zips))
    stubbed.described_change_set()
    stubbed.delete_change_set()
    stubbed.delete_empty_stack()

    said = _deploy(monkeypatch, term, zips, [], dry_run=True)

    assert f"  Create bucket {stubbed.bucket}" in said
    assert said[-1] == "Dry run: nothing was changed"


def _image_spec(tmp_path: Path) -> spec.Spec:
    functions = {"work": {"memory": 1024, "dockerfile": "Dockerfile", "architecture": "x86_64"}}
    raw = {"project": "proj", "workspace": ".", "functions": functions}
    return spec.parse(raw, base=tmp_path)


@pytest.fixture
def docker(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Path:
    """A `docker` that builds an image with `IMAGE_TAG`'s ID, and logs each command it's given."""
    log = tmp_path / "docker.log"
    script = tmp_path / "bin" / "docker"
    script.parent.mkdir()
    script.write_text(
        f"""#!/bin/sh
echo "$@" >> {log}
case $1 in
  login) cat >> {log}; echo >> {log} ;;
  build) while [ "$1" != --iidfile ]; do shift; done; echo sha256:0123456789abcdef99 > "$2" ;;
esac
"""
    )
    script.chmod(0o755)
    monkeypatch.setenv("PATH", str(script.parent), prepend=":")
    return log


def _deploy_image(
    stubbed: Stubbed, monkeypatch: pytest.MonkeyPatch, tmp_path: Path, pushed: list[str] | None
) -> None:
    """Deploys `_image_spec` for the first time, its repository holding the tags `pushed`."""
    zips = {"dispatcher": _zips(tmp_path)["dispatcher"]}
    stubbed.code_bucket(exists=True)
    stubbed.zip_exists(build.code_key("proj", "dispatcher", zips["dispatcher"]))
    stubbed.login()
    stubbed.images(pushed)
    stubbed.no_stack()
    stubbed.no_stack()
    image = {
        "ParameterKey": "WorkImageUri",
        "ParameterValue": f"{REGISTRY}/{REPOSITORY}:{IMAGE_TAG}",
    }
    stubbed.change_set("CREATE", parameters=[*_parameters(stubbed, zips), image])
    stubbed.described_change_set()
    if pushed is None:
        stubbed.create_repository()
    stubbed.execute()
    stubbed.settles("CREATE_COMPLETE")
    monkeypatch.setattr(build, "build", lambda *_: zips)
    cli._deploy(_image_spec(tmp_path), None, from_source=True)


def test_a_first_deploy_of_an_image_builds_it_and_pushes_it_to_a_new_repository(
    stubbed, term, monkeypatch, tmp_path, docker
):
    _deploy_image(stubbed, monkeypatch, tmp_path, pushed=None)

    built, login, password, tagged, pushed = docker.read_text().splitlines()
    assert "--platform linux/amd64" in built
    assert built.endswith(f"--file {tmp_path / 'Dockerfile'} {tmp_path}")
    assert login == f"login --username AWS --password-stdin {REGISTRY}"
    assert password == "password"
    uri = f"{REGISTRY}/{REPOSITORY}:{IMAGE_TAG}"
    assert tagged == f"tag sha256:0123456789abcdef99 {uri}"
    assert pushed == f"push --quiet {uri}"
    said = term.lines()
    assert said.index(f"  Push {uri}") < said.index("Continue?")


def test_an_image_already_pushed_isnt_pushed_again(stubbed, term, monkeypatch, tmp_path, docker):
    _deploy_image(stubbed, monkeypatch, tmp_path, pushed=[IMAGE_TAG])

    assert [line.split()[0] for line in docker.read_text().splitlines()] == ["build"]


def test_delete_deletes_a_project_s_images(stubbed, term, tmp_path):
    stubbed.no_stack()
    stubbed.code_bucket(exists=False)
    stubbed.images([IMAGE_TAG])
    stubbed.delete_repository()

    cli._delete(_image_spec(tmp_path), None)

    assert f"  Delete repository {REPOSITORY} and its 1 images" in term.lines()


def test_list_shows_a_project_s_images(stubbed, capsys, tmp_path):
    stubbed.no_stack()
    stubbed.code_bucket(exists=False)
    stubbed.images([IMAGE_TAG])

    cli._list(_image_spec(tmp_path), None)

    assert capsys.readouterr().out.splitlines()[-2:] == [
        f"Images in {REPOSITORY}:",
        f"  {IMAGE_TAG}",
    ]


def _delete(term: Terminal) -> list[str]:
    cli._delete(_spec(), None)
    return term.lines()


def test_delete_deletes_the_stack_the_zips_and_the_emptied_bucket(stubbed, term):
    zips = ["proj/work-1.zip", "proj/dispatcher-2.zip"]
    stubbed.stack("CREATE_COMPLETE")
    stubbed.code_bucket(exists=True)
    stubbed.zips(zips)
    stubbed.delete_stack()
    stubbed.delete_zips(zips)
    stubbed.delete_bucket()

    said = _delete(term)

    assert f"  Delete its 2 zips from {stubbed.bucket}" in said
    assert said[-1] == "Removed"


def test_delete_keeps_a_bucket_holding_another_project_s_zips(stubbed, term):
    stubbed.stack("CREATE_COMPLETE")
    stubbed.code_bucket(exists=True)
    stubbed.zips(["proj/work-1.zip"])
    stubbed.delete_stack()
    stubbed.delete_zips(["proj/work-1.zip"])
    stubbed.delete_bucket(left=["other/"])

    said = _delete(term)

    assert f"Kept {stubbed.bucket}, which still holds other/" in said


def test_delete_still_removes_zips_left_after_the_stack_went(stubbed, term):
    stubbed.no_stack()
    stubbed.code_bucket(exists=True)
    stubbed.zips(["proj/work-1.zip"])
    stubbed.delete_zips(["proj/work-1.zip"])
    stubbed.delete_bucket()

    assert _delete(term)[-1] == "Removed"


def test_delete_with_nothing_deployed_says_so(stubbed, term):
    stubbed.no_stack()
    stubbed.code_bucket(exists=False)

    assert _delete(term) == [f"There is nothing of proj in {stubbed.region}"]


def _list(stubbed: Stubbed, capsys: pytest.CaptureFixture[str]) -> list[str]:
    cli._list(_spec(), None)
    return capsys.readouterr().out.splitlines()


def test_list_shows_every_resource_the_buckets_and_the_zips(stubbed, capsys):
    stubbed.stack("CREATE_COMPLETE", buckets=["data"])
    stubbed.code_bucket(exists=True)
    stubbed.zips(["proj/work-1.zip"])
    stubbed.stack_resources()

    assert _list(stubbed, capsys) == [
        f"Stack proj in account {stubbed.account}, {stubbed.region}: CREATE_COMPLETE, "
        "updated 2026-11-05 12:00 UTC",
        "  AWS::IAM::Role         proj-WorkRole-X  CREATE_COMPLETE",
        "  AWS::Lambda::Function  proj-dispatcher  CREATE_COMPLETE",
        "  AWS::Lambda::Function  proj-work  CREATE_COMPLETE",
        "Allowed buckets: data",
        f"Zips in {stubbed.bucket}:",
        "  proj/work-1.zip",
    ]


def test_list_shows_zips_left_without_a_stack(stubbed, capsys):
    stubbed.no_stack()
    stubbed.code_bucket(exists=True)
    stubbed.zips(["proj/work-1.zip"])

    lines = _list(stubbed, capsys)

    assert lines[0] == f"There is no proj stack in account {stubbed.account}, {stubbed.region}"
    assert lines[-1] == "  proj/work-1.zip"


def test_list_with_nothing_deployed_says_so(stubbed, capsys):
    stubbed.no_stack()
    stubbed.code_bucket(exists=False)

    assert _list(stubbed, capsys) == [
        f"There is nothing of proj in account {stubbed.account}, {stubbed.region}"
    ]


def _invoke(command: click.Command, argv: list[str]) -> Any:
    return CliRunner().invoke(command, argv, catch_exceptions=False)


@pytest.mark.parametrize(
    "argv",
    [
        ["--region", "eu-west-1", "delete"],
        ["delete", "--region", "eu-west-1"],
        ["--region", "us-east-1", "delete", "--region", "eu-west-1"],
    ],
)
def test_the_region_can_go_before_or_after_the_command(monkeypatch, argv):
    regions = []
    monkeypatch.setattr(cli, "_delete", lambda project, region, **_: regions.append(region))

    _invoke(cli.group(), argv)

    assert regions == ["eu-west-1"]


def test_without_a_region_the_environment_s_is_used(monkeypatch):
    regions = []
    monkeypatch.setattr(cli, "_delete", lambda project, region, **_: regions.append(region))

    _invoke(cli.group(), ["delete"])

    assert regions == [None]


def test_an_application_adds_the_commands_to_its_own_cli_with_its_spec(monkeypatch, tmp_path):
    spec_path = tmp_path / "deploy.toml"
    spec_path.write_text('project = "app"\n[functions.work]\nmemory = 1024\n')
    calls = []

    def deploy(project: spec.Spec, region: str | None, **kwargs: Any) -> None:
        calls.append((project.project, region, kwargs))

    monkeypatch.setattr(cli, "_deploy", deploy)

    @click.group()
    def app() -> None:
        pass

    for command in cli.commands(spec_path):
        app.add_command(command)

    _invoke(app, ["deploy", "--from-source", "--allow-bucket", "a", "--allow-bucket", "b", "--yes"])

    assert calls == [
        ("app", None, {"yes": True, "from_source": True, "allow": ("a", "b"), "dry_run": False})
    ]
    assert set(app.commands) == {"deploy", "delete", "list", "allow-bucket", "build"}


def test_a_failure_is_one_line_saying_why(tmp_path):
    spec_path = tmp_path / "deploy.toml"
    spec_path.write_text('project = "app"\n[functions.work]\nmemory = 1024\n')

    result = CliRunner().invoke(cli.group(), ["--spec", str(spec_path), "deploy"])

    assert result.exit_code == 1
    assert result.output == "Error: app has no release_url: deploy with --from-source\n"


def test_the_echo_release_is_the_one_tagged_with_the_installed_version():
    version = importlib.metadata.version("map-lambda")

    assert release.url(spec.load(cli.ECHO_SPEC)) == (
        f"https://github.com/tomwhite/map-lambda/releases/download/v{version}"
    )


def test_a_release_url_with_anything_but_the_version_is_refused():
    raw = {"project": "p", "release_url": "https://x/{tag}", "functions": {"w": {"memory": 1}}}

    with pytest.raises(SpecError, match="release_url can only contain"):
        spec.parse(raw, base=Path())


def _released(tmp_path: Path) -> tuple[spec.Spec, dict[str, Path]]:
    (tmp_path / "built").mkdir()
    zips = _zips(tmp_path / "built")
    project = dataclasses.replace(
        _spec(),
        release_url=tmp_path.as_uri() + "/v{version}",
        distribution="map-lambda",
        sums=tmp_path / "deploy.sha256",
    )
    release.write(project, zips, tmp_path / "v1.2")
    (tmp_path / "download").mkdir()
    return project, zips


@pytest.fixture
def version_1_2(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(release.importlib.metadata, "version", lambda _: "1.2")


def test_a_release_build_writes_the_checksums_beside_the_spec():
    assert spec.load(cli.ECHO_SPEC).sums == cli.ECHO_SPEC.with_suffix(".sha256")


def test_a_deploy_downloads_the_zips_a_release_build_wrote(tmp_path, version_1_2, term):
    project, built = _released(tmp_path)

    zips = release.download(project, tmp_path / "download")

    assert set(zips) == {"work", "dispatcher"}
    for binary, path in zips.items():
        assert path.read_bytes() == built[binary].read_bytes()
    assert "Downloading work.zip ... done in 0s" in term.lines()


def test_a_zip_the_install_wasnt_built_with_is_refused(tmp_path, version_1_2, term):
    project, _ = _released(tmp_path)
    (tmp_path / "v1.2" / "work.zip").write_bytes(b"tampered")

    with pytest.raises(DeployError, match=r"work\.zip from .* isn't the one this install"):
        release.download(project, tmp_path / "download")


def test_a_missing_release_names_what_it_couldnt_download(tmp_path, monkeypatch, term):
    project, _ = _released(tmp_path)
    monkeypatch.setattr(release.importlib.metadata, "version", lambda _: "9.9")

    with pytest.raises(DeployError, match=r"v9\.9/dispatcher\.zip"):
        release.download(project, tmp_path / "download")


def test_an_install_not_built_by_a_release_says_to_build_from_source(tmp_path, version_1_2):
    project, _ = _released(tmp_path)
    (tmp_path / "deploy.sha256").unlink()

    with pytest.raises(SpecError, match="wasn't built by a release: deploy with --from-source"):
        release.download(project, tmp_path / "download")


def test_a_spec_outside_an_installed_package_has_no_release(tmp_path):
    project = dataclasses.replace(_spec(), release_url="https://x/v{version}")

    with pytest.raises(SpecError, match="outside an installed package"):
        release.url(project)


def test_a_project_with_an_image_has_no_release(tmp_path):
    project = dataclasses.replace(
        _image_spec(tmp_path), release_url="https://x/v{version}", distribution="map-lambda"
    )

    with pytest.raises(SpecError, match="work is a container image"):
        release.url(project)


def test_a_deploy_goes_to_the_region_the_client_invokes_in(monkeypatch):
    monkeypatch.setenv("AWS_REGION", "us-east-1")
    monkeypatch.setenv("AWS_DEFAULT_REGION", "eu-west-1")

    assert cli._session(_spec(), None).region_name == "us-east-1"
    assert cli._session(_spec(), "us-west-2").region_name == "us-west-2"
    assert cli._session(dataclasses.replace(_spec(), region="ap-south-1"), None).region_name == (
        "ap-south-1"
    )

    monkeypatch.delenv("AWS_REGION")
    assert cli._session(_spec(), None).region_name == "eu-west-1"


@pytest.mark.parametrize(
    ("argv", "error"),
    [
        (
            ["deploy", "--from-source", "--allow-bucket", "s3://my-bucket/"],
            "'s3://my-bucket/' isn't a bucket's name: use my-bucket",
        ),
        (
            ["allow-bucket", "s3://my-bucket"],
            "'s3://my-bucket' isn't a bucket's name: use my-bucket",
        ),
        (["allow-bucket", "My_Bucket"], "'My_Bucket' isn't a bucket's name"),
    ],
)
def test_a_bucket_is_allowed_by_name_not_url(monkeypatch, argv, error):
    monkeypatch.setattr(cli, "_deploy", lambda *_, **__: pytest.fail("deployed"))
    monkeypatch.setattr(cli, "_allow_bucket", lambda *_, **__: pytest.fail("allowed"))

    result = CliRunner().invoke(cli.group(), argv)

    assert result.exit_code == 2
    assert error in result.output


def test_a_bucket_allowed_by_url_can_still_be_removed(monkeypatch):
    removed = []
    monkeypatch.setattr(
        cli, "_allow_bucket", lambda _project, _region, bucket, **kw: removed.append((bucket, kw))
    )

    _invoke(cli.group(), ["allow-bucket", "s3://my-bucket", "--remove", "--yes"])

    assert removed == [("s3://my-bucket", {"remove": True, "yes": True})]
