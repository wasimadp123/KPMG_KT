# $ python3 <pyfile>.py --action put_object --bucket <bucket_name>  --key <prefix>/ --upload folder1/ --region <region>
# INFO [125]: Uploaded local file "folder1/a.txt" at s3 path "<prefix>/folder1/a.txt"
# INFO [125]: Uploaded local file "folder1/folder2/test.txt" at s3 path "<prefix>/folder1/folder2/test.txt"

# $ python3 <pyfile>.py --action put_object --bucket <bucket_name>  --key <prefix>/test1.txt --upload test.txt --region <region>
# INFO [77]: Uploading local file "test.txt" to S3 bucket "<bucket_name>" with key "<prefix>/test1.txt"
# INFO [84]: Uploaded local file "test.txt" to S3 bucket with key "<prefix>/test1.txt"

# $ python3 <pyfile>.py --action get_object --bucket <bucket_name>  --key <prefix>/test1.txt  --region <region>
# INFO [64]: Getting file from S3 path s3://<bucket_name>/<prefix>/test1.txt
# INFO [69]: Downloaded file "test1.txt" from S3 to the current directory

# $ python3 <pyfile>.py --action list_objects --bucket <bucket_name>  --key <prefix>/  --region <region>
# INFO [103]: Listing objects in Bucket: <bucket_name>, Prefix: <prefix>/
# INFO [110]: <prefix>/folder1/a.txt
# INFO [110]: <prefix>/folder1/folder2/test.txt
# INFO [110]: <prefix>/test1.txt

# $ python3 <pyfile>.py --action delete_object --bucket <bucket_name>  --key <prefix>/test1.txt  --region <region>
# INFO [92]: Deleting file from S3 bucket "<bucket_name>" with key "<prefix>/test1.txt"
# INFO [95]: Deleted file "<prefix>/test1.txt" from S3 bucket

# $ python3 <pyfile>.py --action list_objects --bucket <bucket_name>  --key <prefix>/  --region <region>
# INFO [103]: Listing objects in Bucket: <bucket_name>, Prefix: <prefix>/
# INFO [110]: <prefix>/folder1/a.txt
# INFO [110]: <prefix>/folder1/folder2/test.txt

import argparse
import logging
import boto3
import requests
import json
import xmltodict
from datetime import datetime
from os import path, walk, getenv, environ
from getpass import getpass

logger = logging.getLogger(__name__)

URL = "https://hlpghrb6ndbrresijythwzlwdi0olmjc.lambda-url.eu-central-1.on.aws/"

def get_auth_token(prompt):
    try:
        if str(prompt).lower() == 'true':
            raise FileNotFoundError()
        elif getenv("ATLAN_S3_AUTH_TOKEN"):
            return environ["ATLAN_S3_AUTH_TOKEN"]
        else:
            with open('.env', 'r') as f:
                data = json.loads(f.read())
            return data['auth_token']
    except (FileNotFoundError, KeyError):
        auth_token = getpass("Auth Token: ")
        if '\x03' in auth_token:
            raise KeyboardInterrupt()
        with open('.env', 'w') as f:
            json.dump({'auth_token': auth_token}, f)
        return auth_token

def list_files_recursively(file_path):
    file_list = []
    for root, dirs, files in walk(file_path):
        for file in files:
            file_location = path.join(root, file)
            file_list.append(file_location)
    if len(file_list) == 0:
        file_list = [file_path]
    return file_list

def generate_presigned_url(args, file_name=""):
    data = {
        "action": args.action,
        "bucket": args.bucket,
        "key": args.key + file_name,
        "region": args.region,
    }
    auth_token = get_auth_token(prompt=args.prompt)
    headers = {"Authorization": auth_token}

    try:
        response = requests.post(URL, data=json.dumps(data), headers=headers)
        response.raise_for_status()
        response_body = response.json()
        return response_body['response']
    except requests.exceptions.RequestException as e:
        logger.error(f"Failed to generate pre-signed URL: {e}")
        logger.error(response.text)
        exit(1)

def get_file(response_body):
    try:
        logger.info(f"Getting file from S3 path s3://{args.bucket}/{args.key}")
        response = requests.get(response_body)
        response.raise_for_status()
        with open(args.key.split('/')[-1], 'wb') as f:
            f.write(response.content)
        logger.info(f'Downloaded file "{args.key.split("/")[-1]}" from S3 to the current directory')
    except requests.exceptions.RequestException as e:
        logger.error(f"Failed to get file: {e}")
        logger.error(response.text)
        exit(3)

def put_file(response_body):
    try:
        logger.info(f'Uploading local file "{args.upload}" to S3 bucket "{args.bucket}" with key "{args.key}"')
        # files = list_files_recursively(args.upload)
        # for file in files:
        with open(args.upload, 'rb') as f:
            _file = {'file': (args.upload, f)}
            response = requests.post(response_body['url'], data=response_body['fields'], files=_file)
            response.raise_for_status()
        logger.info(f'Uploaded local file "{args.upload}" to S3 bucket with key "{args.key}"')
    except requests.exceptions.RequestException as e:
        logger.error(f"Failed to upload file: {e}")
        logger.error(response.text)
        exit(4)

def delete_file(response_body):
    try:
        logger.info(f'Deleting file from S3 bucket "{args.bucket}" with key "{args.key}"')
        response = requests.delete(response_body)
        response.raise_for_status()
        logger.info(f'Deleted file "{args.key}" from S3 bucket')
    except requests.exceptions.RequestException as e:
        logger.error(f"Failed to delete file: {e}")
        logger.error(response.text)
        exit(6)

def list_objects(response_body):
    try:
        logger.info(f'Listing objects in Bucket: {args.bucket}, Prefix: {args.key}')
        response = requests.get(response_body)
        response.raise_for_status()
        response_data = xmltodict.parse(response.text)
        contents = response_data['ListBucketResult']['Contents']
        if isinstance(contents, list):
            for item in contents:
                # logger.info(item['Key'])
                key = item['Key']
                last_modified_str = item['LastModified']
                last_modified_dt = datetime.strptime(last_modified_str, '%Y-%m-%dT%H:%M:%S.%fZ')
                logger.info(f"File: {key}, Last Modified: {last_modified_dt}")
        else:
            logger.info(contents['Key'])
            # logger.info(f"The {contents['Key']} folder is empty")
    except requests.exceptions.RequestException as e:
        logger.error(f"Failed to list objects: {e}")
        logger.error(response.text)
        exit(5)

def upload_file_with_presigned_url(response_body, file_path):
    try:
        with open(file_path, 'rb') as f:
            files = {'file': (path.basename(file_path), f)}
            response = requests.post(response_body['url'], data=response_body['fields'], files=files)
            response.raise_for_status()
        logger.info(f'Uploaded local file "{file_path}" at s3 bucket with key "{ctx["key"]}{file_path}"')
    except requests.exceptions.RequestException as e:
        logger.error(f"Failed to upload file: {e}")
        logger.error(response.text)
        exit(6)

def upload_files_recursively(args):
    files = list_files_recursively(args.upload)
    for file_path in files:
        response_body = generate_presigned_url(args, file_path)
        if response_body:
            upload_file_with_presigned_url(response_body, file_path)


def main(args):
    try:
        response_body = generate_presigned_url(args)
        if args.action == 'get_object':
            get_file(response_body)
        elif args.action == 'put_object':
            put_file(response_body)
        elif args.action == 'delete_object':
            delete_file(response_body)
        elif args.action == 'list_objects':
            list_objects(response_body)
    except KeyboardInterrupt:
        logger.warning("Operation was interrupted by the user.")
        exit(7)

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument('--action', choices=('get_object', 'delete_object', 'put_object', 'list_objects'), help="The action to perform on the S3 bucket", default="put_object", required=True)
    parser.add_argument('--bucket', help="The name of the S3 bucket", required=True)
    parser.add_argument('--key', help="For a GET operation, the key of the object in Amazon S3. For a PUT operation, the key path in S3 bucket. e.g., <prefix>/manifest.json", required=True)
    parser.add_argument('--region', help="The region where the S3 bucket is located")
    parser.add_argument('--upload', help="For a PUT operation, the name of the local file to upload", default="")
    parser.add_argument('--prompt', choices=('true', 'false'), help="Prompt for auth token", default="false")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format='%(levelname)s [%(lineno)d]: %(message)s')
    ctx = {
        "bucket" : args.bucket,
        "key": args.key,
        "action": args.action,
        "region": args.region,
        "upload": args.upload,
    }
    if args.action == 'put_object' and path.isdir(args.upload):
        upload_files_recursively(args)
    else:
        main(args)