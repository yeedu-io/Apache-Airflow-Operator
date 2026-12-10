#
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

"""
Yeedu hook.
This hook enable the submitting and running of jobs to the Yeedu platform. Internally the
operators talk to the ``/spark/job`
"""

import requests
import time
from airflow.hooks.base import BaseHook
from airflow.exceptions import AirflowException
from typing import Optional, Dict, List
import os
from airflow.models import Variable


class YeeduHook(BaseHook):
    """
    YeeduHook provides an interface to interact with the Yeedu API.

    :param token: Yeedu API token.
    :type token: str
    :param hostname: Yeedu API hostname.
    :type hostname: str
    :param workspace_id: The ID of the Yeedu workspace.
    :type workspace_id: int
    :param args: Additional positional arguments.
    :param kwargs: Additional keyword arguments.
    """

    def __init__(self, conf_id: int, tenant_id: str, base_url: str, workspace_id: int, connection_id: str,
                 token_variable_name: str, *args, **kwargs) -> None:
        """
        Initializes YeeduHook with the necessary configurations to communicate with the Yeedu API.

        :param tenant_id: Yeedu API tenant_id.
        :param base_url: Yeedu API base_url.
        :param workspace_id: The ID of the Yeedu workspace.
        """

        super().__init__(*args, **kwargs)
        self.tenant_id: str = tenant_id
        self.conf_id = conf_id
        self.workspace_id = workspace_id
        self.connection_id = connection_id
        self.base_url: str = base_url
        self.token_variable_name = token_variable_name

        # For pipeline flow, connection_id will be None - use master token connection for SSL config
        if self.connection_id:
            self.connection = self.get_connection(self.connection_id)
        else:
            # Use master token connection for SSL configuration in pipeline flow
            self.connection = self.get_connection("yeedu_master_token")

        self.YEEDU_SSL_CERT_FILE = self.connection.extra_dejson.get(
            'YEEDU_SSL_CERT_FILE')
        self.YEEDU_AIRFLOW_VERIFY_SSL = self.connection.extra_dejson.get(
            'YEEDU_AIRFLOW_VERIFY_SSL', 'true')
        self.session = requests.Session()
        self.session.verify = self.check_ssl()
        self.yeedu_auth_type = None
        self.request_timeout = (30, 60)  # 30 seconds connect, 60 seconds reads
        # Always include Connection: close in default headers to prevent CLOSE_WAIT issues
        self._headers: dict = {
            'accept': 'application/json',
            'Content-Type': 'application/json',
            'Connection': 'close'
        }
        self.auth_token = None

    def set_headers(self, new_header: dict):
        self._headers.update(new_header)

    def get_headers(self):
        return self._headers

    def get_session(self):
        return self.session

    def check_ssl(self):
        try:
            # if not provided set to true by default
            if self.YEEDU_AIRFLOW_VERIFY_SSL == 'true':

                # check for the ssl cert dir
                if not self.YEEDU_SSL_CERT_FILE:
                    self.log.error("SSL verification is on but no certificate file is configured. Contact your administrator.")
                    raise AirflowException("SSL verification is on but no certificate file is configured. Contact your administrator.")
                else:
                    # check if the file exists or not
                    if os.path.isfile(self.YEEDU_SSL_CERT_FILE):
                        return self.YEEDU_SSL_CERT_FILE
                    else:
                        self.log.error(f"SSL certificate file '{self.YEEDU_SSL_CERT_FILE}' does not exist. Contact your administrator.")
                        raise AirflowException(f"SSL certificate file '{self.YEEDU_SSL_CERT_FILE}' does not exist. Contact your administrator.")
            elif self.YEEDU_AIRFLOW_VERIFY_SSL == 'false':
                self.log.info("SSL verification is disabled.")
                return False

            else:
                self.log.error(f"SSL verification setting '{self.YEEDU_AIRFLOW_VERIFY_SSL}' is not valid. Contact your administrator.")
                raise AirflowException(f"SSL verification setting '{self.YEEDU_AIRFLOW_VERIFY_SSL}' is not valid. Contact your administrator.")

        except Exception as e:
            self.log.error(f"SSL verification configuration failed: {e}")
            raise AirflowException(e)

    def get_auth_details(self):

        auth_type = self.get_auth_type()

        if auth_type in ['AAD', 'LDAP']:
            username = self.connection.login
            password = self.connection.password
            if not username or not password:
                raise AirflowException(
                    f"Username or password is not set in the connection '{self.connection_id}'")
            return auth_type, username, password, None
        elif auth_type == 'AZURE_SSO':
            if self.check_token():
                token = self.get_token()
                return auth_type, None, None, token
            else:
                raise AirflowException(
                    "The authentication type is set to Azure_SSO. Please provide a token to schedule jobs or notebooks.")
        else:
            raise AirflowException(
                f"Authentication type '{auth_type}' is not supported. Supported types: LDAP, AAD, AZURE_SSO.")

    def _api_request(self, method: str, url: str, data=None, params: Optional[Dict] = None, max_attempts: int = 5, delay: int = 20, skip_retry: bool = False, headers: Optional[Dict] = None) -> requests.Response:
        """
        Makes an HTTP request to the Yeedu API with retries.

        :param method: The HTTP method (GET, POST, etc.).
        :param url: The URL of the API endpoint.
        :param data: The JSON data for the request.
        :param params: Optional dictionary of query parameters.
        :param max_attempts: Maximum number of retry attempts.
        :param delay: Delay between retries in seconds.
        :param skip_retry: If True, skip the retry logic and return the response directly.
        :param headers: Optional custom headers (overrides default headers if provided).
        :return: The API response.
        :raises AirflowException: If continuous request failures reach the threshold.
        """
        attempts_failure: int = 0
        response = None
        # Reason for the most recent failed attempt, added to the final error
        last_error: Optional[str] = None

        # Ensure session headers are up to date before each request
        if self.auth_token and 'Authorization' not in self.session.headers:
            self.session.headers.update(
                {'Authorization': f"Bearer {self.auth_token}"})

        # Use custom headers if provided, otherwise use default headers
        request_headers = headers if headers is not None else self.get_headers()

        try:
            # Single attempt if skip_retry is True
            if skip_retry:
                response = self.session.request(
                    method=method,
                    url=url,
                    headers=request_headers,
                    json=data,
                    params=params,
                    timeout=self.request_timeout
                )
                # Force-load content to ensure the connection completes
                _ = response.content
                return response

            # Normal retry logic
            last_request_exc = None
            while attempts_failure < max_attempts:
                try:
                    response = self.session.request(
                        method=method,
                        url=url,
                        headers=request_headers,
                        json=data,
                        params=params,
                        timeout=self.request_timeout
                    )

                    # Force-load content to ensure the connection completes
                    _ = response.content

                    if response.status_code in [200, 201, 409]:
                        return response
                    else:
                        attempts_failure += 1
                        last_error = f"status {response.status_code}: {response.text}"
                        self.log.warning(
                            f"API request failed with status {response.status_code}: {response.text} (attempt {attempts_failure}/{max_attempts})")

                except Exception as e:
                    last_request_exc = e
                    attempts_failure += 1
                    last_error = f"{type(e).__name__}: {e}"
                    self.log.warning(
                        f"API request failed due to exception: {e} (attempt {attempts_failure}/{max_attempts})")

                # No wait after the final attempt
                if attempts_failure < max_attempts:
                    self.log.info(f"Retrying in {delay} seconds...")
                    time.sleep(delay)

            error_message = f"API request failed after {max_attempts} attempts"
            if last_error:
                error_message += f". Last error: {last_error}"

            raise AirflowException(error_message) from last_request_exc

        except Exception as e:
            raise AirflowException(f"API request error: {e}") from e

    def check_token(self):
        """
        Checks whether the token variable name is set.
        :return: True if the token variable name is set, False otherwise.
        """

        if self.token_variable_name is not None:
            return True
        else:
            return False

    def get_token(self):
        """
        Retrieves the token from Airflow Variables.

        :return: The token value if available, or None if not found.
        :raises ValueError: If there is an issue retrieving the token.
        """
        try:
            token = Variable.get(self.token_variable_name, default_var=None)
            return token
        except Exception as e:
            self.log.error(
                f"Failed to retrieve token from variable '{self.token_variable_name}': {str(e)}")
            raise ValueError(
                f"Failed to retrieve authentication token: {str(e)}")

    def get_auth_type(self):
        """
        Retrieves the authentication type from the Yeedu API.
        :return: The authentication type (e.g., LDAP, AAD, AZURE_SSO).
        :raises AirflowException: If there is an error in getting the auth type.
        """

        try:
            auth_url = self.base_url+'login/auth_type'
            auth_response = self._api_request('GET', auth_url)
            self.yeedu_auth_type = auth_response.json().get('auth_type')
            self.log.debug(
                f"Authentication type: {self.yeedu_auth_type}")
            return self.yeedu_auth_type

        except Exception as e:
            self.log.error(f"Failed to retrieve authentication type: {e}")
            raise AirflowException(e) from e

    def yeedu_login(self, context):
        """
        Logs in to the Yeedu API and retrieves an authentication token.

        :return: The authentication token.
        :raises AirflowException: If there is an issue during the login process or if an unsupported auth type is returned.
        """
        try:
            auth_type, username, password, token = self.get_auth_details()
            if auth_type in ['LDAP', 'AAD']:
                login_url = self.base_url+'login'

                data = {
                    "username": f"{username}",
                    "password": f"{password}",
                    "auth_type": f"{auth_type}",
                    "timeout": "infinity"
                }
                login_response = self._api_request('POST', login_url, data)
                if login_response.status_code == 200:
                    self.auth_token = login_response.json().get('token')
                    self.set_headers({
                        "Authorization": f"Bearer {self.auth_token}"
                    })
                    self.session.headers.update(self.get_headers())
                    self.associate_tenant()
                    return self.auth_token

            elif auth_type == 'AZURE_SSO':
                if token is not None:
                    self.auth_token = token
                    self.set_headers({
                        "Authorization": f"Bearer {self.auth_token}"
                    })
                    self.session.headers.update(self.get_headers())
                    self.associate_tenant()
                    return token
            else:
                raise AirflowException(
                    f"Authentication type '{auth_type}' is not supported. Supported types: LDAP, AAD, AZURE_SSO.")
        except Exception as e:
            self.log.error(f"Login to Yeedu failed: {e}")
            raise AirflowException(e)

    def yeedu_logout(self):
        try:
            # Construct the logout URL
            logout_url = self.base_url+'logout'

            # Make the POST request to associate the tenant
            logout_response = self._api_request('POST', logout_url)

            if logout_response.status_code == 200:
                self.log.info(
                    f'Successfully logged out (Status Code: {logout_response.status_code})')
                self.log.debug(
                    f'Logout response: {logout_response.text}')
                return 0
            else:
                raise AirflowException(logout_response.text)
        except Exception as e:
            self.log.error(f"Logout from Yeedu failed: {e}")
            raise AirflowException(e)

    def associate_tenant(self):
        """
        Associates a tenant to the user in the Yeedu API.

        :return: 0 if the tenant is successfully associated.
        :raises AirflowException: If there is an issue associating the tenant or if the response is not successful.
        """
        try:
            # Construct the tenant URL
            tenant_url = self.base_url + f'user/select/{self.tenant_id}'

            # Make the POST request to associate the tenant
            tenant_associate_response = self._api_request('POST', tenant_url)

            if tenant_associate_response.status_code == 201:
                self.log.info(
                    f"Tenant '{self.tenant_id}' associated successfully")
                self.log.debug(
                    f'Tenant association response: {tenant_associate_response.json()}')
                return 0
            else:
                raise AirflowException(tenant_associate_response.text)
        except Exception as e:
            # Only ignore if the error text matches the "already associated" message
            error_text = str(e)
            if (
                f"Association to the tenant Id: {self.tenant_id}" in error_text and
                "is not allowed for the current session." in error_text
            ):
                self.log.info(
                    f"Tenant '{self.tenant_id}' is already associated with the current session"
                )
                return 0
            self.log.error(f"Failed to associate tenant: {e}")
            raise AirflowException(e)

    def yeedu_health_check(self) -> int:
        """
        Hitting Health Check API
        """
        health_check_url: str = self.base_url + f'healthCheck'
        return self._api_request('GET', health_check_url)

    def submit_job(self, job_id: str, task_cluster_id: int = None, is_background: bool = True, 
                   arguments: str = None, conf: List[str] = None, 
                   task_name: str = None, dag_id: str = None, dag_run_id: str = None, 
                   task_instance_id: str = None, try_number: int = None,
                   map_index: int = None) -> int:
        """
        Submits a job to Yeedu.

        :param job_id: The job ID.
        :param task_cluster_id: Optional cluster ID to run the job on
        :param is_background: Whether this is a background job (default: True)
        :param arguments: Optional arguments to pass to the job
        :param conf: Optional configuration for the job
        :param task_name: Optional task name
        :param dag_id: Optional DAG ID
        :param dag_run_id: Optional DAG run ID
        :param task_instance_id: Optional task instance ID
        :param try_number: Optional try number
        :return: The ID of the submitted job.
        """

        try:
            job_url: str = self.base_url + \
                f'workspace/{self.workspace_id}/spark/job/run'
            data: dict = {
                'job_id': job_id,
                'is_background': is_background
            }

            if task_cluster_id is not None:
                data['cluster_id'] = task_cluster_id
            if arguments is not None:
                data['arguments'] = arguments
            if conf is not None:
                data['conf'] = conf
            if task_name is not None:
                data['task_name'] = task_name
            if dag_id is not None:
                data['dag_id'] = dag_id
            if dag_run_id is not None:
                data['dag_run_id'] = dag_run_id
            if task_instance_id is not None:
                data['task_instance_id'] = task_instance_id
            if try_number is not None:
                data['try_number'] = try_number
            if map_index is None:
                map_index = -1
            data['map_index'] = map_index

            self.log.info(
                "Submitting job %s for task '%s', attempt %s%s.",
                data.get('job_id'),
                data.get('task_name'),
                data.get('try_number'),
                f", loop item {data['map_index']}" if (data.get('map_index') is not None and data['map_index'] >= 0) else "",
            )

            response = self._api_request('POST', job_url, data)
            api_status_code = response.status_code
            response_json = response.json()
            
            if api_status_code == 200:
                run_id = response_json.get('run_id')
                if run_id:
                    return run_id
                else:
                    raise AirflowException(response_json)
            else:
                raise AirflowException(response.text)

        except Exception as e:
            raise AirflowException(e)

    def get_job_status(self, run_id: int) -> requests.Response:
        """
        Retrieves the status of a Yeedu job.

        :param run_id: The ID of the job.
        :return: The API response containing job status.
        """
        try:
            job_status_url: str = self.base_url + \
                f'workspace/{self.workspace_id}/spark/job/run/{run_id}'
            return self._api_request('GET', job_status_url)
        except Exception as e:
            self.log.error(
                f"Failed to retrieve status for job run ID {run_id}: {e}")
            raise AirflowException(e)

    def get_job_logs(self, run_id: int, log_type: str, last_n_lines: int = None) -> str:
        """
        Retrieves logs for a Yeedu job.

        :param run_id: The ID of the job.
        :param log_type: The type of logs to retrieve ('stdout' or 'stderr').
        :param last_n_lines: Optional number of last lines to retrieve from the logs.

        :return: The log content as a string for the specified job run and log type.
        """
        try:
            self.log.info(
                f"Fetching logs for job run {run_id}, log type: {log_type}, last_n_lines: {last_n_lines}")

            logs_url: str = self.base_url + \
                f'workspace/{self.workspace_id}/spark/job/run/{run_id}/log/{log_type}'

            params = {}

            if last_n_lines is not None:
                params["last_n_lines"] = last_n_lines

            return self._api_request('GET', logs_url, params=params).text

        except Exception as e:
            raise AirflowException(e)

    def kill_job(self, run_id: int, skip_retry: bool = False):
        try:
            job_kill_url = self.base_url + \
                f'workspace/{self.workspace_id}/spark/job/run/stop/{run_id}'
            self.log.info(f"Attempting to stop job with run ID {run_id}")
            response = self._api_request(
                'POST', job_kill_url, skip_retry=skip_retry)
            if response.status_code == 201:
                self.log.info(f"Successfully stopped job with run ID {run_id}")
        except Exception as e:
            self.log.error(f"Failed to stop job with run ID {run_id}: {e}")
            raise AirflowException(e)

    def wait_for_completion(self, run_id: int) -> str:
        """
        Waits for the completion of a Yeedu job and retrieves its final status.

        :param run_id: The ID of the job.
        :return: The final status of the job.
        :raises AirflowException: If continuous API failures reach the threshold.
        """
        try:
            while True:
                time.sleep(5)

                try:
                    # check job_status
                    response: requests.Response = self.get_job_status(run_id)
                    api_status_code: int = response.status_code
                    self.log.debug(
                        f"Job status API response code: {api_status_code}")

                    if api_status_code == 200:

                        job_status: str = response.json().get('run_status')
                        self.log.info(
                            f"Run ID {run_id} status: {job_status}")
                        if job_status in ['DONE', 'ERROR', 'TERMINATED', 'KILLED', 'STOPPED']:
                            return job_status
                    else:
                        raise AirflowException(
                            f"Failed to get job status, API returned status code: {api_status_code}")

                except Exception as e:
                    raise AirflowException(
                        f"Error while checking job status: {e}")

        except Exception as e:
            self.log.error(
                f"Error while waiting for job completion: {e}")
            raise AirflowException(
                f"Error while waiting for job completion: {e}")

    def get_user_info(self) -> requests.Response:
        """
        Retrieves information about the currently authenticated user.

        :return: The API response containing user information.
        :raises AirflowException: If there is an issue retrieving user information.
        """
        try:
            user_info_url: str = self.base_url + 'user/info'
            self.log.debug(f"Retrieving user info from {user_info_url}")
            response = self._api_request('GET', user_info_url)
            return response
        except Exception as e:
            self.log.error(f"Failed to retrieve user info: {e}")
            raise AirflowException(e)

    def update_notebook_cluster(self, notebook_id: int, cluster_id: int):
        """
        Update a notebook's configuration to point to a specific cluster.
        """
        try:
            self.log.info(
                f"Updating notebook {notebook_id} to use cluster {cluster_id}")

            url = self.base_url + f"workspace/{self.workspace_id}/notebook"
            params = {"notebook_id": notebook_id}
            payload = {
                "cluster_id": int(cluster_id)
            }

            resp = self._api_request('PUT', url, data=payload, params=params)
            if resp.status_code not in [200, 201]:
                raise AirflowException(
                    f"Failed to update notebook cluster. Status: {resp.status_code}, Body: {resp.text}")
            return resp
        except Exception as e:
            self.log.error(f"Notebook cluster update failed: {e}")
            raise AirflowException(e)

    def update_job_cluster(self, job_id: int, cluster_id: int):
        """
        Update a spark job's configuration to point to a specific cluster.
        """
        try:
            self.log.info(f"Updating job {job_id} to use cluster {cluster_id}")
            url = self.base_url + f"workspace/{self.workspace_id}/spark/job"
            params = {"job_id": job_id}
            payload = {
                "cluster_id": int(cluster_id)
            }

            resp = self._api_request('PUT', url, data=payload, params=params)
            if resp.status_code not in [200, 201]:
                raise AirflowException(
                    f"Failed to update job cluster. Status: {resp.status_code}, Body: {resp.text}")
            return resp
        except Exception as e:
            self.log.error(f"Job cluster update failed: {e}")
            raise AirflowException(e)

    def get_notebook_logs(self, run_id: int, log_type: str, last_n_lines: int = None) -> str:
        """
        Retrieve logs for a Yeedu notebook run.

        :param run_id: The ID of the notebook run.
        :param log_type: The type of logs to retrieve ('stdout' or 'stderr').
        :param last_n_lines: Optional number of last lines to retrieve from the logs.

        :return: The log content as a string for the specified notebook run and log type.
        """
        try:
            self.log.info(
                f"Fetching logs for notebook run {run_id}, log type: {log_type}, last_n_lines: {last_n_lines}")
            logs_url: str = self.base_url + \
                f"workspace/{self.workspace_id}/notebook/run/{run_id}/log/{log_type}"

            params = {}

            if last_n_lines is not None:
                params["last_n_lines"] = last_n_lines

            return self._api_request('GET', logs_url, params=params).text
        except Exception as e:
            self.log.error(
                f"Failed to fetch notebook logs for run {run_id}: {e}")
            raise AirflowException(e)

    def get_notebook_workflow_errors(self, run_id: int) -> List[str]:
        """
        Retrieve workflow errors for a notebook run.

        Endpoint: /workspace/{workspace_id}/notebook/run/{run_id}/workflow/errors
        Returns a list of error strings (may be empty).
        """
        try:
            url = self.base_url + \
                f"workspace/{self.workspace_id}/notebook/run/{run_id}/workflow/errors"
            resp = self._api_request('GET', url)
            if resp.status_code == 200:
                payload = resp.json() or {}
                data = payload.get("data", []) or []
                return [str(d.get("error", "")) for d in data if d]
            return []
        except Exception as e:
            self.log.warning(
                f"Failed to fetch notebook workflow errors for run {run_id}: {e}")
            raise AirflowException(e)

    def get_job_workflow_errors(self, run_id: int) -> List[str]:
        """
        Retrieve workflow errors for a spark job run.

        Endpoint: /workspace/{workspace_id}/spark/job/run/{run_id}/workflow/errors
        Returns a list of error strings (may be empty).
        """
        try:
            url = self.base_url + \
                f"workspace/{self.workspace_id}/spark/job/run/{run_id}/workflow/errors"
            resp = self._api_request('GET', url)
            if resp.status_code == 200:
                payload = resp.json() or {}
                data = payload.get("data", []) or []
                return [str(d.get("error", "")) for d in data if d]
            return []
        except Exception as e:
            self.log.warning(
                f"Failed to fetch job workflow errors for run {run_id}: {e}")
            raise AirflowException(e)
            
    def get_master_token(self) -> str:
        """Retrieve master token from 'yeedu_master_token' Airflow connection"""
        conn = BaseHook.get_connection("yeedu_master_token")
        return conn.password

    def create_user_token(self, username: str, tenant_id: str) -> dict:
        """
        Create user token using master token
        POST /api/v1/user/token
        with username and tenant_id
        Returns: {'token_id': ..., 'token': ...}
        """
        url = self.base_url + "user/token"
        master_token = self.get_master_token()
        custom_headers = {
            'accept': 'application/json',
            'Content-Type': 'application/json',
            'Connection': 'close',
            'Authorization': f'Bearer {master_token}'
        }
        payload = {"username": username, "tenant_id": tenant_id}
        resp = self._api_request('POST', url, data=payload, headers=custom_headers)
        if resp.status_code in [200, 201]:
            return resp.json()
        else:
            raise AirflowException(
                f"Failed to create user token. Status: {resp.status_code}, Body: {resp.text}")

    def delete_user_token(self, token_id: str):
        """
        Delete user token using the generated user token (from session auth)
        DELETE /api/v1/user/token/{token_id}
        """
        url = self.base_url + f"user/token/{token_id}"
        resp = self._api_request('DELETE', url, skip_retry=True)
        if resp.status_code not in [200, 201, 204]:
            self.log.warning(
                f"Failed to delete user token. Status: {resp.status_code}, Body: {resp.text}")
        
    def get_workspace_details(self, workspace_id: int) -> dict:
        """
        Fetch workspace details to get tenant_id
        GET /api/v1/workspace?workspace_id={workspace_id}
        Returns: {'tenant_id': ..., ...}
        """
        self.log.debug(f"Fetching details for workspace {workspace_id}")
        url = self.base_url + "workspace"
        self.log.debug(f"Workspace details URL: {url}")
        params = {"workspace_id": workspace_id}
        self.log.debug(f"Workspace details params: {params}")
        master_token = self.get_master_token()
        custom_headers = {
            'accept': 'application/json',
            'Content-Type': 'application/json',
            'Connection': 'close',
            'Authorization': f'Bearer {master_token}'
        }
        resp = self._api_request('GET', url, params=params, headers=custom_headers)
        if resp.status_code == 200:
            return resp.json()
        else:
            raise AirflowException(
                f"Failed to fetch workspace details. Status: {resp.status_code}, Body: {resp.text}")
        
    def _get_username_dagid_from_context(self, context):
        dag = context.get('dag')
        dag_run = context.get('dag_run')
        
        # Try runtime config first
        username = dag_run.conf.get('owner') if dag_run else None
        
        # Fallback to default_args
        if not username:
            username = dag.default_args.get('owner') if dag else None
            
        dag_id = dag.dag_id if dag else None

        return username, dag_id

    # -------------------------------------------------------------------------
    # Phase 4 — Pipeline cluster promotion helpers
    # -------------------------------------------------------------------------

    def get_workspace_cluster_ids(self, workspace_id: int):
        """
        Clusters the workspace can run on: attached to it and enabled (the list the pipeline UI offers).
        Returns a set of cluster ids, or None when the list could not be read (then no cluster is skipped for it).
        """
        url = self.base_url + f"ac/workspace/{workspace_id}/clusters"
        try:
            resp = self._api_request('GET', url, params={'enable': 'true', 'all': 'true'}, max_attempts=2, delay=5)
            if resp.status_code != 200:
                raise AirflowException(f"status {resp.status_code}: {resp.text}")
            return {
                int(row['cluster_info']['cluster_id'])
                for row in resp.json() or []
                if (row.get('cluster_info') or {}).get('cluster_id') is not None
            }
        except Exception as e:
            self.log.warning(f"Could not read the clusters of workspace {workspace_id}; no fallback cluster is skipped for availability: {e}")
            return None

    def get_run_cluster_id(self, run_id: int, run_type: str):
        """Cluster a job run ('job') or notebook run ('notebook') ran on, or None if it cannot be read."""
        try:
            if run_type == 'notebook':
                resp = self._api_request('GET', self.base_url + f"workspace/{self.workspace_id}/notebook/run/{run_id}", max_attempts=2, delay=5)
                conf = resp.json().get('notebook_conf') if resp.status_code == 200 else None
            else:
                resp = self.get_job_status(run_id)
                conf = resp.json().get('job_conf') if resp.status_code == 200 else None
            cluster_id = ((conf or {}).get('cluster_info') or {}).get('cluster_id')
            return int(cluster_id) if cluster_id is not None else None
        except Exception as e:
            self.log.warning(f"Could not read the cluster of run {run_id}: {e}")
            return None

    def next_fallback_cluster_index(self, cluster_ids: list, start_index: int, clusters_tried: list, usable_cluster_ids=None):
        """
        Index of the next fallback cluster to try, from start_index on, or None when none is left.
        Skips a cluster an earlier attempt already ran on, and one the workspace can no longer use
        (detached or disabled); each skip is logged so the run log says why a listed cluster was not used.
        Example: own cluster 1086 failed, cluster_ids=[1086, 1096, 1109], 1109 detached → 1086 skipped, 1096 tried.
        """
        tried = set(clusters_tried or [])
        for index in range(max(start_index, 0), len(cluster_ids or [])):
            cluster_id = cluster_ids[index]
            if cluster_id in tried:
                self.log.info(f"Skipping fallback cluster {cluster_id}: an earlier attempt of this task already ran on it")
                continue
            if usable_cluster_ids is not None and cluster_id not in usable_cluster_ids:
                self.log.info(f"Skipping fallback cluster {cluster_id}: it is no longer available to workspace {self.workspace_id} (detached or disabled)")
                continue
            return index
        return None

    def get_pipeline(self, workspace_id: int, pipeline_id: int) -> dict:
        """Fetch the current pipeline spec (GET /workspace/{workspace_id}/pipeline/{pipeline_id})."""
        url = self.base_url + f"workspace/{workspace_id}/pipeline/{pipeline_id}"
        resp = self._api_request('GET', url)
        if resp.status_code == 200:
            return resp.json()
        raise AirflowException(
            f"Failed to GET pipeline {pipeline_id}. Status: {resp.status_code}, Body: {resp.text}")

    def update_pipeline(self, workspace_id: int, pipeline_id: int, edit_pipeline_body: dict) -> dict:
        """Update the pipeline spec (PUT /workspace/{workspace_id}/pipeline/{pipeline_id})."""
        url = self.base_url + f"workspace/{workspace_id}/pipeline/{pipeline_id}"
        resp = self._api_request('PUT', url, data=edit_pipeline_body)
        if resp.status_code in [200, 201]:
            return resp.json()
        raise AirflowException(
            f"Failed to PUT pipeline {pipeline_id}. Status: {resp.status_code}, Body: {resp.text}")

    # Task types that can hold a task_cluster_id / cluster_ids.
    # condition_task, switch_case_task, for_each_task, sleep_task, run_job_task
    # are CLUSTER_ID_RESTRICTED in the REST API and therefore cannot be
    # promotion targets. Only these five types can ever trigger cluster bumps.
    _PROMOTABLE_TASK_TYPES = {
        'notebook_task', 'spark_jar_task', 'spark_python_task',
        'spark_scala_task', 'sql_task',
    }

    @staticmethod
    def _rebuild_email_notifications(notifications_list, has_on_start=False):
        """
        Convert the GET pipeline_notifications / task_notifications array format
        into the PUT email_notifications dict format.

        GET shape  : [{emails: [...], notification_event_type: {name: "On Success"}}, ...]
        PUT shape  : {on_success: [...], on_failure: [...]}   (pipeline-level)
                     {on_start: [...], on_success: [...], on_failure: [...]} (task-level)
        """
        result = {}
        for notif in (notifications_list or []):
            event_name = (notif.get('notification_event_type') or {}).get('name', '')
            emails = notif.get('emails') or []
            if not emails:
                continue
            if event_name == 'On Start' and has_on_start:
                result['on_start'] = emails
            elif event_name == 'On Success':
                result['on_success'] = emails
            elif event_name == 'On Failure':
                result['on_failure'] = emails
        return result or None

    @staticmethod
    def _strip_pipeline_params(task_params: dict, pipeline_params: dict) -> dict:
        """
        Return only the task-specific subset of task_params.

        Airflow automatically merges DAG-level params (pipeline.params) into every
        task's params at DAG load time, so the GET response's task.parameters
        contains the full merged set.  Before writing them back in a PUT body we
        strip any key whose value is *identical* to the pipeline-level value —
        those came from the merge, not from the original task definition.

        Keys where the task intentionally overrides a pipeline param with a
        *different* value (e.g. a Jinja template string like
        ``{{ job.parameters.env }}``) are preserved.
        """
        if not task_params or not pipeline_params:
            return task_params
        return {k: v for k, v in task_params.items()
                if k not in pipeline_params or pipeline_params[k] != v}

    def _build_edit_pipeline_from_get_response(self, pipeline_response: dict) -> dict:
        """
        Convert the GET /pipeline/{id} response shape into the PUT request body shape.

        The GET response uses nested objects (task_cluster, task_run_condition,
        spark_job_id, pipeline_notifications, task_notifications); the PUT body
        uses flat fields (task_cluster_id, run_if, job_id, email_notifications).

        PUT now requires tasks/tags/params/max_active_runs/is_paused/schedule_cron/
        email_notifications on every request — the REST API no longer preserves
        omitted fields, it clears them. So this always emits all seven, using GET's
        value where present and the field's empty form ([] / {} / null) otherwise.
        schedule_timezone has no server-side fallback either, so it's round-tripped
        too whenever GET has one, to avoid silently clearing it on every edit.

        Fields injected into the GET response by the service layer (from Airflow):
          - Pipeline: schedule_cron, is_paused, max_active_runs, tags, params
          - Task / for-each inner task: retries, retry_delay, parameters
        All of these are round-tripped correctly.

        Pipeline-level fields stored in the DB and returned directly from GET:
          - default_start_date, end_date, schedule_timezone

        Task parameters in the GET response are the Airflow-merged set
        (pipeline.params + task-specific params, task wins on conflict).
        _strip_pipeline_params() restores the original task-specific-only subset
        before the PUT body is sent, preventing pipeline-param drift on promotions.
        """
        pipeline = pipeline_response.get('pipeline', {})
        tasks = pipeline_response.get('tasks', []) or []
        pipeline_params = pipeline.get('params') or {}

        # is_paused/max_active_runs/tags/params are only ever absent together,
        # when the GET response's Airflow-DAG-details merge didn't happen (DAG
        # not parsed yet, or Airflow unreachable at GET time) — see
        # services/PipelineService.js getPipelineById's early return. In that
        # case we can't tell "genuinely empty" apart from "unknown", so refuse
        # rather than silently sending values (e.g. is_paused=False,
        # max_active_runs=1) that could reset real pipeline state.
        if pipeline.get('is_paused') is None:
            raise AirflowException(
                f"Pipeline {pipeline.get('pipeline_id')} is still being set up. Try again in a minute."
            )

        edit_tasks = []
        for task in tasks:
            task_cluster = task.get('task_cluster') or {}
            depends_on_raw = task.get('depends_on') or []

            raw_params = task.get('parameters') or {}
            task_specific_params = self._strip_pipeline_params(raw_params, pipeline_params) or None

            edit_task = {
                'task_key': task['name'],
                'run_if': (task.get('task_run_condition') or {}).get('name'),
                'task_cluster_id': task_cluster.get('cluster_id'),
                'cluster_ids': task.get('cluster_ids'),
                # retries / retry_delay / parameters are injected into the GET
                # response by the service layer from Airflow DAG task data.
                'retries': task.get('retries'),
                'retry_delay': task.get('retry_delay'),
                'parameters': task_specific_params,
                'depends_on': [
                    ({'task_key': d['task_name']} if d.get('outcome') is None
                     else {'task_key': d['task_name'], 'outcome': d['outcome']})
                    for d in depends_on_raw if d.get('task_name')
                ],
            }

            # Reconstruct task-level email_notifications from task_notifications
            # (stored in pipeline_task_notification table, returned per-task in GET)
            task_email = self._rebuild_email_notifications(
                task.get('task_notifications'), has_on_start=True)
            if task_email:
                edit_task['email_notifications'] = task_email

            # Map job-based task type sub-objects (GET uses spark_job_id, PUT uses job_id)
            for t_type in ['notebook_task', 'spark_jar_task', 'spark_python_task',
                           'spark_scala_task', 'sql_task']:
                sub = task.get(t_type)
                if sub and sub.get('spark_job_id'):
                    edit_task[t_type] = {'job_id': sub['spark_job_id']}

            run_job = task.get('run_job_task')
            if run_job and run_job.get('pipeline_id'):
                edit_task['run_job_task'] = {'pipeline_id': run_job['pipeline_id']}

            # Pass control-flow task metadata through as-is (same shape in GET and PUT)
            for t_type in ['condition_task', 'switch_case_task', 'sleep_task']:
                if task.get(t_type) is not None:
                    edit_task[t_type] = task[t_type]

            fe = task.get('for_each_task')
            if fe:
                inner = fe.get('task') or {}
                inner_cluster = (inner.get('task_cluster') or {}).get('cluster_id')
                inner_sub = {}
                # Job-type inner tasks (GET spark_job_id → PUT job_id)
                for t_type in ['notebook_task', 'spark_jar_task', 'spark_python_task',
                               'spark_scala_task', 'sql_task']:
                    sub = inner.get(t_type)
                    if sub and sub.get('spark_job_id'):
                        inner_sub[t_type] = {'job_id': sub['spark_job_id']}
                # Nested pipeline inside for_each (run_job_task — allowed in for_each)
                inner_run_job = inner.get('run_job_task')
                if inner_run_job and inner_run_job.get('pipeline_id'):
                    inner_sub['run_job_task'] = {'pipeline_id': inner_run_job['pipeline_id']}
                # sleep_task is allowed inside for_each; condition_task is restricted
                # but the GET SQL includes it defensively for legacy data — pass through
                for t_type in ['sleep_task', 'condition_task']:
                    if inner.get(t_type) is not None:
                        inner_sub[t_type] = inner[t_type]
                raw_inner_params = inner.get('parameters') or {}
                inner_specific_params = self._strip_pipeline_params(raw_inner_params, pipeline_params) or None
                inner_task_dict = {
                    'task_key': inner.get('name'),
                    'task_cluster_id': inner_cluster,
                    'cluster_ids': inner.get('cluster_ids'),
                    # retries / retry_delay / parameters injected from Airflow by service
                    'retries': inner.get('retries'),
                    'retry_delay': inner.get('retry_delay'),
                    'parameters': inner_specific_params,
                    **inner_sub,
                }
                # Reconstruct inner task email_notifications from task_notifications
                inner_task_email = self._rebuild_email_notifications(
                    inner.get('task_notifications'), has_on_start=True)
                if inner_task_email:
                    inner_task_dict['email_notifications'] = inner_task_email
                # Strip None values from inner task
                inner_task_dict = {k: v for k, v in inner_task_dict.items() if v is not None}
                edit_task['for_each_task'] = {
                    'inputs': fe.get('inputs'),
                    'concurrency': fe.get('concurrency'),
                    'task': inner_task_dict,
                }

            # Strip None values — PUT body treats missing fields as "no change"
            edit_task = {k: v for k, v in edit_task.items() if v is not None}
            edit_tasks.append(edit_task)

        # Pipeline-level email_notifications, reconstructed from pipeline_notifications
        # (stored in pipeline_notification table, returned at top level in GET).
        # Required on every PUT, so this is {} rather than omitted when there are none.
        pipeline_email = self._rebuild_email_notifications(
            pipeline_response.get('pipeline_notifications'), has_on_start=False) or {}

        # These 7 fields are required on every PUT (the API no longer preserves
        # an omitted field — it clears it), so they're always included here.
        # tags/params only come back None when the Airflow merge didn't run at
        # all, which is already guarded against above; schedule_cron is the one
        # field that's legitimately None (no schedule configured) even when the
        # merge did run, and the API accepts null for it.
        edit_pipeline = {
            'name': pipeline.get('name'),
            'tasks': edit_tasks,
            'tags': pipeline.get('tags') or [],
            'params': pipeline.get('params') or {},
            'max_active_runs': pipeline.get('max_active_runs'),
            'is_paused': pipeline.get('is_paused'),
            'schedule_cron': pipeline.get('schedule_cron'),
            'email_notifications': pipeline_email,
        }

        # description is DB-backed and IS preserved by the API when omitted, so
        # it's only sent when GET has a value, same as before.
        # default_start_date/end_date/schedule_timezone are DB-backed but NOT
        # preserved when omitted — the API nulls them out on any PUT that
        # doesn't include them, same as the 7 required fields above — so these
        # are round-tripped too whenever GET has a value, to avoid silently
        # clearing them on unrelated edits (e.g. an is_paused toggle).
        # them when GET actually has a value, same as before.
        if pipeline.get('description') is not None:
            edit_pipeline['description'] = pipeline['description']
        for field in ['default_start_date', 'end_date', 'schedule_timezone']:
            val = pipeline.get(field)
            if val is not None:
                edit_pipeline[field] = val

        return edit_pipeline

    def promote_pipeline_task_cluster(self, workspace_id: int, pipeline_id: int,
                                      task_key: str, successful_cluster_id: int,
                                      clusters_tried: list, usable_cluster_ids=None):
        """
        After a successful cluster bump in a pipeline run, persist the working cluster
        to the pipeline task so future runs start directly on it.

        clusters_tried: all clusters attempted up to and including the successful one.
        All are removed from cluster_ids. The successful one becomes task_cluster_id.

        Example: cluster_ids=[1,2,3,4], success on 3, clusters_tried=[1,2,3]
        Result:  task_cluster_id=3, cluster_ids=[4]

        usable_cluster_ids: clusters the workspace can still use. A fallback it can no longer use (detached or
        disabled since the pipeline was saved) is removed too, because the save rejects it and it can never run.
        """
        self.log.info(
            f"Promoting cluster {successful_cluster_id} to task_cluster_id "
            f"for task '{task_key}' in pipeline {pipeline_id}. "
            f"Clusters tried (to be removed): {clusters_tried}")

        # Step 1: GET current pipeline spec
        pipeline_response = self.get_pipeline(workspace_id, pipeline_id)

        # Step 2: Find target task and apply promotion
        tasks = pipeline_response.get('tasks') or []
        task_found = False
        tried_set = set(clusters_tried)

        for task in tasks:
            if task.get('name') == task_key:
                # Only promotable task types can have task_cluster_id / cluster_ids.
                # condition_task, switch_case_task, for_each_task, sleep_task and
                # run_job_task are CLUSTER_ID_RESTRICTED in the API and can never
                # trigger cluster bumps — skip silently if we encounter one.
                task_type_info = task.get('pipeline_task_type') or {}
                task_type_name = task_type_info.get('name', '')
                promotable_type_names = {
                    'Notebook', 'Jar', 'Python', 'Scala', 'SQL',
                }
                if task_type_name and task_type_name not in promotable_type_names:
                    self.log.warning(
                        f"Task '{task_key}' has type '{task_type_name}' which cannot "
                        f"have a cluster assignment — skipping promotion")
                    return

                task['task_cluster'] = {'cluster_id': successful_cluster_id}
                old_cluster_ids = task.get('cluster_ids') or []
                unusable = [cid for cid in old_cluster_ids
                            if cid not in tried_set and usable_cluster_ids is not None and cid not in usable_cluster_ids]
                for cid in unusable:
                    self.log.info(
                        f"Removing fallback cluster {cid} from task '{task_key}': it is no longer available to workspace {workspace_id}")
                task['cluster_ids'] = [cid for cid in old_cluster_ids if cid not in tried_set and cid not in unusable]
                task_found = True
                self.log.info(
                    f"Task '{task_key}': task_cluster_id={successful_cluster_id}, "
                    f"remaining cluster_ids={task['cluster_ids']}")
                break

        if not task_found:
            self.log.warning(
                f"Task '{task_key}' not found in pipeline {pipeline_id} — skipping promotion")
            return

        # Step 3: Rebuild EditPipeline body from updated GET response
        edit_pipeline_body = self._build_edit_pipeline_from_get_response(pipeline_response)

        # Step 4: PUT pipeline — updates DB and regenerates DAG file atomically
        self.update_pipeline(workspace_id, pipeline_id, edit_pipeline_body)
        self.log.info(
            f"Cluster promotion complete for task '{task_key}' in pipeline {pipeline_id}")