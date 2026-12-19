#!/usr/bin/env python3
"""
A minimal in-memory mock of the AWS Glue Data Catalog API (JSON 1.1 protocol), for the sqllogictests.

Every request is POST / with `X-Amz-Target: AWSGlue.<Operation>` and a JSON body. The mock checks the SigV4
signature of every request against the secret of its access key (`--credentials key:secret`, default
`mock_key:mock_secret`), and starts with the database `default` in every catalog.

Usage:
    python3 glue_mock_server.py [--port 5556] [--credentials key:secret]

Any other path is a path-style S3 bucket in memory (GET/HEAD with ranges, PUT, DELETE, ListObjectsV2 and multipart
uploads), so tables can live under `s3://<bucket>/...` with an S3 secret of `ENDPOINT '127.0.0.1:<port>'`,
`URL_STYLE 'path'` and `USE_SSL false`. S3 requests are not checked for signatures.

GET /__requests returns how many requests of each operation the mock served, GET /__reset forgets every catalog.
"""

import argparse
import hashlib
import hmac
import json
import threading
import time
import uuid
import zlib
from email.utils import formatdate
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, unquote, urlsplit
from xml.sax.saxutils import escape

_lock = threading.Lock()
_catalogs = {}
_requests = {}
_credentials = {}
# S3: "<bucket>/<key>" -> (data, mtime); upload id -> {part number: data}
_objects = {}
_uploads = {}


class GlueError(Exception):
    def __init__(self, error_type, message, status=400):
        super().__init__(message)
        self.error_type = error_type
        self.message = message
        self.status = status


def _hmac(key, data):
    return hmac.new(key, data.encode(), hashlib.sha256).digest()


def sigv4_signature(method, path, query, headers, signed_headers, body, secret, amz_date, region, service):
    """The SigV4 signature of a request; `headers` maps lower-case names to values"""
    canonical_headers = "".join(f"{name}:{headers.get(name, '').strip()}\n" for name in signed_headers)
    canonical_request = "\n".join(
        [method, path, query, canonical_headers, ";".join(signed_headers), hashlib.sha256(body).hexdigest()]
    )
    date = amz_date[:8]
    scope = f"{date}/{region}/{service}/aws4_request"
    string_to_sign = "\n".join(
        ["AWS4-HMAC-SHA256", amz_date, scope, hashlib.sha256(canonical_request.encode()).hexdigest()]
    )
    key = _hmac(_hmac(_hmac(_hmac(("AWS4" + secret).encode(), date), region), service), "aws4_request")
    return hmac.new(key, string_to_sign.encode(), hashlib.sha256).hexdigest()


def _self_test():
    # the get-vanilla case of the AWS SigV4 test suite
    signature = sigv4_signature(
        "GET",
        "/",
        "",
        {"host": "example.amazonaws.com", "x-amz-date": "20150830T123600Z"},
        ["host", "x-amz-date"],
        b"",
        "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY",
        "20150830T123600Z",
        "us-east-1",
        "service",
    )
    assert signature == "5fa00fa31553b73ebf1942676e86291e8372ff2a2260956d9b8aae1d763fbf31", signature


def _verify_signature(handler, body):
    auth = handler.headers.get("Authorization", "")
    if not auth.startswith("AWS4-HMAC-SHA256 "):
        raise GlueError("MissingAuthenticationTokenException", "Missing SigV4 Authorization header", 403)
    fields = {}
    for part in auth[len("AWS4-HMAC-SHA256 ") :].split(","):
        name, _, value = part.strip().partition("=")
        fields[name] = value
    key_id, date, region, service, _ = fields["Credential"].split("/")
    if key_id not in _credentials:
        raise GlueError("UnrecognizedClientException", f"The security token included in the request is invalid", 403)
    if service != "glue":
        raise GlueError("InvalidSignatureException", f"Signed for service '{service}', expected 'glue'", 403)
    signed_headers = fields["SignedHeaders"].split(";")
    headers = {name.lower(): value for name, value in handler.headers.items()}
    amz_date = headers.get("x-amz-date", "")
    if amz_date[:8] != date:
        raise GlueError("InvalidSignatureException", "The date of X-Amz-Date and of the credential scope differ", 403)
    expected = sigv4_signature(
        "POST", "/", "", headers, signed_headers, body, _credentials[key_id], amz_date, region, service
    )
    if expected != fields["Signature"]:
        raise GlueError("InvalidSignatureException", "The request signature we calculated does not match", 403)


def _catalog(body):
    catalog_id = body.get("CatalogId", "default")
    if catalog_id not in _catalogs:
        _catalogs[catalog_id] = {"default": {"database": {"Name": "default", "CatalogId": catalog_id}, "tables": {}}}
    return _catalogs[catalog_id]


def _database(body, name_key="DatabaseName"):
    name = body.get(name_key)
    database = _catalog(body).get(name.lower() if name else name)
    if database is None:
        raise GlueError("EntityNotFoundException", f"Database {name} not found.")
    return database


def _table(body):
    database = _database(body)
    name = body.get("TableName", body.get("Name", ""))
    table = database["tables"].get(name.lower())
    if table is None:
        raise GlueError("EntityNotFoundException", f"Table {name} not found.")
    return table


def _page(items, body, key):
    start = int(body.get("NextToken") or 0)
    limit = int(body.get("MaxResults") or 100)
    result = {key: items[start : start + limit]}
    if start + limit < len(items):
        result["NextToken"] = str(start + limit)
    return result


def _partition_key(values):
    return json.dumps(values)


def _make_partition(body, table, partition_input):
    descriptor = dict(partition_input.get("StorageDescriptor") or {})
    if not body.get("ExcludeColumnSchema"):
        descriptor.setdefault("Columns", table["StorageDescriptor"].get("Columns", []))
    return {
        "Values": partition_input["Values"],
        "DatabaseName": table["DatabaseName"],
        "TableName": table["Name"],
        "CreationTime": time.time(),
        "StorageDescriptor": descriptor,
        "Parameters": partition_input.get("Parameters", {}),
    }


def _partition_output(partition, exclude_columns):
    result = json.loads(json.dumps(partition))
    if exclude_columns:
        result["StorageDescriptor"].pop("Columns", None)
    return result


def handle(operation, body):
    if operation == "GetDatabases":
        databases = [entry["database"] for entry in _catalog(body).values()]
        return _page(sorted(databases, key=lambda d: d["Name"]), body, "DatabaseList")
    if operation == "GetDatabase":
        return {"Database": _database(body, "Name")["database"]}
    if operation == "CreateDatabase":
        database_input = body["DatabaseInput"]
        name = database_input["Name"].lower()
        catalog = _catalog(body)
        if name in catalog:
            raise GlueError("AlreadyExistsException", f"Database {name} already exists.")
        database = dict(database_input)
        database["Name"] = name
        database["CatalogId"] = body.get("CatalogId", "default")
        catalog[name] = {"database": database, "tables": {}}
        return {}
    if operation == "DeleteDatabase":
        _database(body, "Name")
        del _catalog(body)[body["Name"].lower()]
        return {}
    if operation == "GetTables":
        tables = [entry["table"] for entry in _database(body)["tables"].values()]
        return _page(sorted(tables, key=lambda t: t["Name"]), body, "TableList")
    if operation == "GetTable":
        return {"Table": _table(body)["table"]}
    if operation == "CreateTable":
        database = _database(body)
        table_input = body["TableInput"]
        name = table_input["Name"].lower()
        if name in database["tables"]:
            raise GlueError("AlreadyExistsException", f"Table {name} already exists.")
        table = json.loads(json.dumps(table_input))
        table["Name"] = name
        table["DatabaseName"] = database["database"]["Name"]
        table["CreateTime"] = time.time()
        table["CatalogId"] = body.get("CatalogId", "default")
        database["tables"][name] = {"table": table, "partitions": {}}
        return {}
    if operation == "UpdateTable":
        database = _database(body)
        table_input = body["TableInput"]
        entry = database["tables"].get(table_input["Name"].lower())
        if entry is None:
            raise GlueError("EntityNotFoundException", f"Table {table_input['Name']} not found.")
        table = json.loads(json.dumps(table_input))
        table["Name"] = entry["table"]["Name"]
        table["DatabaseName"] = entry["table"]["DatabaseName"]
        table["CreateTime"] = entry["table"].get("CreateTime")
        table["UpdateTime"] = time.time()
        table["CatalogId"] = entry["table"].get("CatalogId")
        entry["table"] = table
        return {}
    if operation == "DeleteTable":
        database = _database(body)
        _table(body)
        del database["tables"][body["Name"].lower()]
        return {}
    if operation == "GetPartitions":
        entry = _table(body)
        partitions = list(entry["partitions"].values())
        segment = body.get("Segment")
        if segment:
            total = int(segment["TotalSegments"])
            number = int(segment["SegmentNumber"])
            partitions = [
                p for p in partitions if zlib.crc32(_partition_key(p["Values"]).encode()) % total == number
            ]
        partitions = [_partition_output(p, body.get("ExcludeColumnSchema")) for p in partitions]
        return _page(partitions, body, "Partitions")
    if operation == "GetPartition":
        entry = _table(body)
        partition = entry["partitions"].get(_partition_key(body["PartitionValues"]))
        if partition is None:
            raise GlueError("EntityNotFoundException", "Cannot find partition.")
        return {"Partition": _partition_output(partition, False)}
    if operation == "CreatePartition":
        entry = _table(body)
        partition_input = body["PartitionInput"]
        key = _partition_key(partition_input["Values"])
        if key in entry["partitions"]:
            raise GlueError("AlreadyExistsException", "Partition already exists.")
        if len(partition_input["Values"]) != len(entry["table"].get("PartitionKeys", [])):
            raise GlueError("InvalidInputException", "The number of partition values does not match.")
        entry["partitions"][key] = _make_partition(body, entry["table"], partition_input)
        return {}
    if operation == "BatchCreatePartition":
        entry = _table(body)
        inputs = body["PartitionInputList"]
        if len(inputs) > 100:
            raise GlueError("InvalidInputException", "At most 100 partitions can be created at once.")
        errors = []
        for partition_input in inputs:
            key = _partition_key(partition_input["Values"])
            if key in entry["partitions"]:
                errors.append(
                    {
                        "PartitionValues": partition_input["Values"],
                        "ErrorDetail": {"ErrorCode": "AlreadyExistsException", "ErrorMessage": "Partition exists."},
                    }
                )
                continue
            entry["partitions"][key] = _make_partition(body, entry["table"], partition_input)
        return {"Errors": errors}
    if operation == "DeletePartition":
        entry = _table(body)
        key = _partition_key(body["PartitionValues"])
        if key not in entry["partitions"]:
            raise GlueError("EntityNotFoundException", "Cannot find partition.")
        del entry["partitions"][key]
        return {}
    if operation == "UpdatePartition":
        entry = _table(body)
        key = _partition_key(body["PartitionValueList"])
        if key not in entry["partitions"]:
            raise GlueError("EntityNotFoundException", "Cannot find partition.")
        partition_input = body["PartitionInput"]
        new_key = _partition_key(partition_input["Values"])
        if new_key != key and new_key in entry["partitions"]:
            raise GlueError("AlreadyExistsException", "Partition already exists.")
        partition = entry["partitions"].pop(key)
        partition["Values"] = partition_input["Values"]
        partition["StorageDescriptor"] = partition_input.get("StorageDescriptor", partition["StorageDescriptor"])
        partition["Parameters"] = partition_input.get("Parameters", partition.get("Parameters", {}))
        entry["partitions"][new_key] = partition
        return {}
    raise GlueError("InvalidActionException", f"Operation {operation} is not supported by the mock")


#-----------------------------------------------------------------------------------------------------------------------
# S3
#-----------------------------------------------------------------------------------------------------------------------
def _s3_location(path):
    parts = urlsplit(path)
    return unquote(parts.path.lstrip("/")), {name: values[0] for name, values in parse_qs(parts.query, True).items()}


def _etag(data):
    return '"' + hashlib.md5(data).hexdigest() + '"'


def _s3_list(handler, bucket, query):
    prefix = query.get("prefix", "")
    delimiter = query.get("delimiter", "")
    start_after = query.get("continuation-token", query.get("start-after", ""))
    max_keys = int(query.get("max-keys", "1000"))
    keys = sorted(key[len(bucket) + 1 :] for key in _objects if key.startswith(bucket + "/"))
    contents = []
    prefixes = []
    truncated = False
    for key in keys:
        if not key.startswith(prefix) or (start_after and key <= start_after):
            continue
        if delimiter:
            rest = key[len(prefix) :]
            if delimiter in rest:
                common = prefix + rest.split(delimiter, 1)[0] + delimiter
                if common not in prefixes:
                    prefixes.append(common)
                continue
        if len(contents) >= max_keys:
            truncated = True
            break
        contents.append(key)
    xml = ['<?xml version="1.0" encoding="UTF-8"?>', '<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">']
    xml.append(f"<Name>{escape(bucket)}</Name><Prefix>{escape(prefix)}</Prefix><KeyCount>{len(contents)}</KeyCount>")
    xml.append(f"<MaxKeys>{max_keys}</MaxKeys><IsTruncated>{'true' if truncated else 'false'}</IsTruncated>")
    if truncated:
        xml.append(f"<NextContinuationToken>{escape(contents[-1])}</NextContinuationToken>")
    for key in contents:
        data, mtime = _objects[bucket + "/" + key]
        modified = time.strftime("%Y-%m-%dT%H:%M:%S.000Z", time.gmtime(mtime))
        xml.append(
            f"<Contents><Key>{escape(key)}</Key><LastModified>{modified}</LastModified><ETag>{escape(_etag(data))}</ETag>"
            f"<Size>{len(data)}</Size><StorageClass>STANDARD</StorageClass></Contents>"
        )
    for common in prefixes:
        xml.append(f"<CommonPrefixes><Prefix>{escape(common)}</Prefix></CommonPrefixes>")
    xml.append("</ListBucketResult>")
    handler._respond_raw(200, "\n".join(xml).encode(), "application/xml")


def _s3_error(handler, status, code, message):
    body = f'<?xml version="1.0" encoding="UTF-8"?><Error><Code>{code}</Code><Message>{escape(message)}</Message></Error>'
    handler._respond_raw(status, body.encode(), "application/xml", head=handler.command == "HEAD")


def handle_s3(handler, body):
    location, query = _s3_location(handler.path)
    bucket, _, key = location.partition("/")
    method = handler.command
    with _lock:
        _requests["S3." + method] = _requests.get("S3." + method, 0) + 1
        if not key:
            if method == "GET":
                return _s3_list(handler, bucket, query)
            if method == "POST" and "delete" in query:
                # DeleteObjects
                deleted = []
                for part in body.decode().split("<Key>")[1:]:
                    name = part.split("</Key>", 1)[0]
                    _objects.pop(bucket + "/" + name, None)
                    deleted.append(f"<Deleted><Key>{name}</Key></Deleted>")
                result = '<?xml version="1.0" encoding="UTF-8"?><DeleteResult>' + "".join(deleted) + "</DeleteResult>"
                return handler._respond_raw(200, result.encode(), "application/xml")
            return handler._respond_raw(200, b"", "application/xml", head=method == "HEAD")
        name = bucket + "/" + key
        if method in ("GET", "HEAD"):
            if name not in _objects:
                return _s3_error(handler, 404, "NoSuchKey", "The specified key does not exist.")
            data, mtime = _objects[name]
            headers = {"ETag": _etag(data), "Last-Modified": formatdate(mtime, usegmt=True), "Accept-Ranges": "bytes"}
            requested = handler.headers.get("Range")
            if method == "GET" and requested and requested.startswith("bytes="):
                start, _, end = requested[6:].partition("-")
                start = int(start)
                end = min(int(end) if end else len(data) - 1, len(data) - 1)
                headers["Content-Range"] = f"bytes {start}-{end}/{len(data)}"
                return handler._respond_raw(206, data[start : end + 1], "application/octet-stream", headers)
            return handler._respond_raw(200, data, "application/octet-stream", headers, head=method == "HEAD")
        if method == "PUT":
            if "uploadId" in query:
                _uploads[query["uploadId"]][int(query["partNumber"])] = body
                return handler._respond_raw(200, b"", "application/xml", {"ETag": _etag(body)})
            _objects[name] = (body, time.time())
            return handler._respond_raw(200, b"", "application/xml", {"ETag": _etag(body)})
        if method == "POST" and "uploads" in query:
            upload_id = uuid.uuid4().hex
            _uploads[upload_id] = {}
            result = (
                '<?xml version="1.0" encoding="UTF-8"?><InitiateMultipartUploadResult><Bucket>'
                f"{escape(bucket)}</Bucket><Key>{escape(key)}</Key><UploadId>{upload_id}</UploadId>"
                "</InitiateMultipartUploadResult>"
            )
            return handler._respond_raw(200, result.encode(), "application/xml")
        if method == "POST" and "uploadId" in query:
            parts = _uploads.pop(query["uploadId"], {})
            data = b"".join(parts[number] for number in sorted(parts))
            _objects[name] = (data, time.time())
            result = (
                '<?xml version="1.0" encoding="UTF-8"?><CompleteMultipartUploadResult><Bucket>'
                f"{escape(bucket)}</Bucket><Key>{escape(key)}</Key><ETag>{escape(_etag(data))}</ETag>"
                "</CompleteMultipartUploadResult>"
            )
            return handler._respond_raw(200, result.encode(), "application/xml")
        if method == "DELETE":
            if "uploadId" in query:
                _uploads.pop(query["uploadId"], None)
            else:
                _objects.pop(name, None)
            return handler._respond_raw(204, b"", "application/xml")
    return _s3_error(handler, 405, "MethodNotAllowed", f"{method} is not supported by the mock")


class GlueHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def _body(self):
        length = int(self.headers.get("Content-Length", 0))
        return self.rfile.read(length) if length else b""

    def _is_s3(self):
        return not self.path.startswith("/__") and urlsplit(self.path).path not in ("", "/")

    def do_HEAD(self):
        handle_s3(self, b"")

    def do_PUT(self):
        handle_s3(self, self._body())

    def do_DELETE(self):
        handle_s3(self, self._body())

    def do_GET(self):
        if self._is_s3():
            handle_s3(self, b"")
        elif self.path.startswith("/__requests"):
            with _lock:
                self._respond(200, dict(_requests))
        elif self.path.startswith("/__reset"):
            with _lock:
                _catalogs.clear()
                _requests.clear()
                _objects.clear()
                _uploads.clear()
            self._respond(200, {})
        else:
            self._respond(404, {"__type": "UnknownOperationException", "message": "GET is not supported"})

    def do_POST(self):
        raw = self._body()
        if self._is_s3():
            return handle_s3(self, raw)
        target = self.headers.get("X-Amz-Target", "")
        operation = target.split(".", 1)[1] if target.startswith("AWSGlue.") else ""
        try:
            _verify_signature(self, raw)
            body = json.loads(raw or b"{}")
            with _lock:
                _requests[operation] = _requests.get(operation, 0) + 1
                result = handle(operation, body)
            self._respond(200, result)
        except GlueError as error:
            self._respond(error.status, {"__type": error.error_type, "message": error.message})
        except (KeyError, ValueError, TypeError) as error:
            self._respond(400, {"__type": "InvalidInputException", "message": f"Invalid request: {error!r}"})

    def _respond(self, status, body):
        data = json.dumps(body, default=str).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/x-amz-json-1.1")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def _respond_raw(self, status, data, content_type, headers=None, head=False):
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(data)))
        for name, value in (headers or {}).items():
            self.send_header(name, value)
        self.end_headers()
        if not head:
            self.wfile.write(data)

    def log_message(self, format, *args):
        pass


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--port", type=int, default=5556)
    parser.add_argument("--credentials", action="append", default=[])
    args = parser.parse_args()
    _self_test()
    for credential in args.credentials or ["mock_key:mock_secret"]:
        key, _, secret = credential.partition(":")
        _credentials[key] = secret
    server = ThreadingHTTPServer(("127.0.0.1", args.port), GlueHandler)
    print(f"Glue mock listening on http://127.0.0.1:{args.port}", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    server.server_close()


if __name__ == "__main__":
    main()
