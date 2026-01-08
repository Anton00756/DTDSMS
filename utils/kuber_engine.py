import yaml
from kubernetes import client, config

from utils import helper

LOGGER = helper.get_logger()
NAMESPACE = 'analytics'
JOB_PATH = '/work_dir/flink_job.yaml'


class KuberEngineException(Exception):
    pass


class KuberEngine:
    STATIC_KUBER_PARAMS = dict(
        group='flink.apache.org', version='v1beta1', namespace=NAMESPACE, plural='flinkdeployments'
    )

    def __init__(self):
        config.load_incluster_config()
        self.api = client.CustomObjectsApi()
        with open(JOB_PATH, 'r', encoding='utf-8') as file:
            self.job_yaml = yaml.safe_load(file)

    def get_job_status(self, name: str):
        info = self.api.get_namespaced_custom_object(name=name, **self.STATIC_KUBER_PARAMS)
        return info.get('status', {}).get('jobStatus', {}).get('state', 'NOT_RUNNING')

    def start_job(self) -> str:
        try:
            response = self.api.create_namespaced_custom_object(body=self.job_yaml, **self.STATIC_KUBER_PARAMS)
            return response['metadata']['name']
        except client.exceptions.ApiException as error:
            raise KuberEngineException from error

    def stop_job(self, job_cluster: str):
        self.api.delete_namespaced_custom_object(name=job_cluster, **self.STATIC_KUBER_PARAMS)
