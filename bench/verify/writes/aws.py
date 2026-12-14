"""The suites' catalog and storage: AWS (S3 objects, the Glue Iceberg REST catalog, through
SigV4-signed requests without boto3) or, with REST_URI set, a local Iceberg REST catalog whose
warehouse is a local directory.

AWS credentials come from the AWS CLI's credential chain (`aws configure export-credentials`).
"""

import datetime
import hashlib
import hmac
import json
import os
import subprocess
import threading
import urllib.error
import urllib.parse
import urllib.request

REGION = os.environ.get("AWS_REGION") or os.environ.get("AWS_DEFAULT_REGION")
_lock = threading.Lock()
_credentials = {}


def credentials():
    """The current credentials, refreshed five minutes before they expire."""
    with _lock:
        expiry = _credentials.get("Expiration")
        now = datetime.datetime.now(datetime.timezone.utc)
        if not _credentials or (expiry and datetime.datetime.fromisoformat(
                expiry.replace("Z", "+00:00")) - now < datetime.timedelta(minutes=5)):
            out = subprocess.run(["aws", "configure", "export-credentials", "--format", "process"],
                                 check=True, capture_output=True, text=True).stdout
            _credentials.clear()
            _credentials.update(json.loads(out))
        return dict(_credentials)


def account():
    """The AWS account of the current credentials."""
    return subprocess.run(["aws", "sts", "get-caller-identity", "--query", "Account", "--output", "text"],
                          check=True, capture_output=True, text=True).stdout.strip()


def _sign(key, message):
    return hmac.new(key, message.encode(), hashlib.sha256).digest()


def request(method, url, service, body=b"", headers=None, region=REGION):
    """Sends a SigV4-signed request; returns (status, headers, body bytes)."""
    creds = credentials()
    parts = urllib.parse.urlsplit(url)
    now = datetime.datetime.now(datetime.timezone.utc)
    stamp, day = now.strftime("%Y%m%dT%H%M%SZ"), now.strftime("%Y%m%d")
    payload = hashlib.sha256(body).hexdigest()
    headers = {k.lower(): v for k, v in (headers or {}).items()}
    headers.update({"host": parts.netloc, "x-amz-date": stamp, "x-amz-content-sha256": payload})
    if creds.get("SessionToken"):
        headers["x-amz-security-token"] = creds["SessionToken"]
    query = "&".join(f"{urllib.parse.quote(k, safe='-_.~')}={urllib.parse.quote(v, safe='-_.~')}"
                     for k, v in sorted(urllib.parse.parse_qsl(parts.query, keep_blank_values=True)))
    path = urllib.parse.quote(urllib.parse.unquote(parts.path) or "/", safe="/-_.~")
    signed = ";".join(sorted(headers))
    canonical = "\n".join([method, path, query,
                           "".join(f"{k}:{headers[k].strip()}\n" for k in sorted(headers)),
                           signed, payload])
    scope = f"{day}/{region}/{service}/aws4_request"
    to_sign = "\n".join(["AWS4-HMAC-SHA256", stamp, scope, hashlib.sha256(canonical.encode()).hexdigest()])
    key = _sign(_sign(_sign(_sign(("AWS4" + creds["SecretAccessKey"]).encode(), day), region), service),
                "aws4_request")
    signature = hmac.new(key, to_sign.encode(), hashlib.sha256).hexdigest()
    headers["authorization"] = (f"AWS4-HMAC-SHA256 Credential={creds['AccessKeyId']}/{scope}, "
                                f"SignedHeaders={signed}, Signature={signature}")
    req = urllib.request.Request(url, data=body or None, method=method, headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=60) as response:
            return response.status, dict(response.headers), response.read()
    except urllib.error.HTTPError as error:
        return error.code, dict(error.headers), error.read()


def s3_get(uri, byte_range=None):
    """The bytes of an s3:// object, or of `byte_range` = (start, end inclusive) of it."""
    bucket, key = uri.removeprefix("s3://").removeprefix("s3a://").split("/", 1)
    headers = {"range": f"bytes={byte_range[0]}-{byte_range[1]}"} if byte_range else {}
    status, _, body = request("GET", f"https://{bucket}.s3.{REGION}.amazonaws.com/"
                              f"{urllib.parse.quote(key)}", "s3", headers=headers)
    if status not in (200, 206):
        raise RuntimeError(f"GET {uri}: {status} {body[:200]!r}")
    return body


class RestCatalog:
    """An Iceberg REST catalog: Glue's for an account, signed for `region`, or an unsigned one."""

    def __init__(self, base, region=None):
        self.base = base
        self.region = region

    def _call(self, method, path, document=None):
        body = json.dumps(document).encode() if document is not None else b""
        headers = {"content-type": "application/json"} if body else None
        if self.region:
            status, _, out = request(method, self.base + path, "glue", body, headers, self.region)
        else:
            req = urllib.request.Request(self.base + path, data=body or None, method=method,
                                         headers=headers or {})
            try:
                with urllib.request.urlopen(req, timeout=60) as response:
                    status, out = response.status, response.read()
            except urllib.error.HTTPError as error:
                status, out = error.code, error.read()
        if status >= 300:
            raise RuntimeError(f"{method} {path}: {status} {out[:300]!r}")
        return json.loads(out) if out else {}

    def load_table(self, namespace, table):
        """The table's LoadTableResult: `metadata-location` and `metadata`."""
        return self._call("GET", f"/namespaces/{namespace}/tables/{table}")

    def create_table(self, namespace, document):
        return self._call("POST", f"/namespaces/{namespace}/tables", document)

    def commit_table(self, namespace, table, document):
        """Commits `requirements` and `updates` to a table; returns the new LoadTableResult."""
        return self._call("POST", f"/namespaces/{namespace}/tables/{table}", document)

    def drop_table(self, namespace, table):
        return self._call("DELETE", f"/namespaces/{namespace}/tables/{table}")


def catalog(glue_account=None):
    """The catalog the suites write: the REST catalog at REST_URI, or Glue's of the account."""
    uri = os.environ.get("REST_URI")
    if uri:
        return RestCatalog(uri.rstrip("/") + "/v1")
    if not REGION:
        raise SystemExit("set AWS_REGION to the region of the Glue catalog")
    return RestCatalog(f"https://glue.{REGION}.amazonaws.com/iceberg/v1/catalogs/"
                       f"{glue_account or account()}", REGION)


def default_warehouse(glue_account=None):
    """WAREHOUSE, the catalog's warehouse."""
    warehouse = os.environ.get("WAREHOUSE")
    if not warehouse:
        raise SystemExit("set WAREHOUSE to the catalog's warehouse (s3://BUCKET/PREFIX with Glue)")
    return warehouse


def local_path(uri):
    """The local path of a file: URI, or None for an object store's.

    As in url_to_object_path, Iceberg's partition escapes are literal parts of the key.
    Only %20 names a local space: partition values encode spaces as +.
    """
    if uri.startswith("file:"):
        return urllib.parse.urlsplit(uri).path.replace("%20", " ")
    return None


def under(uri, location):
    """Whether `uri` is under `location`; file: URIs compare by path, as `file:/a` and `file:///a`
    name the same file."""
    path, root = local_path(uri), local_path(location)
    if path is not None and root is not None:
        return path.startswith(root.rstrip("/") + "/")
    return uri.startswith(location)


def get_object(uri, byte_range=None):
    """The bytes of a file: or s3:// object, or of `byte_range` = (start, end inclusive) of it."""
    path = local_path(uri)
    if path is None:
        return s3_get(uri, byte_range)
    with open(path, "rb") as f:
        if not byte_range:
            return f.read()
        f.seek(byte_range[0])
        return f.read(byte_range[1] - byte_range[0] + 1)
