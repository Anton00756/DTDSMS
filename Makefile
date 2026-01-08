IMAGE_LIST = data_generator orchestrator pyflink result_viewer

image = result_viewer
only_up = true

build:
	@docker build -t tosha/$(image)_image:latest -f docker_files/$(image)/Dockerfile .

full_build:
	@$(foreach image_name, $(IMAGE_LIST), \
		docker build -t tosha/$(image_name)_image:latest -f docker_files/$(image_name)/Dockerfile .;)

prepare_helm:
	@helm install my-cert-manager cert-manager/cert-manager
	@helm install flink-operator flink-kubernetes-operator-1.13.0-helm.tgz

up: down
	@kubectl apply -f kuber/namespace.yaml
	@kubectl apply -f kuber/test/zookeeper/
	@kubectl apply -f kuber/test/kafka/
	@kubectl apply -f kuber/test/minio/
	@kubectl apply -f kuber/test/redis/
	@kubectl apply -f kuber/test/greenplum/
	@kubectl apply -f kuber/test/data_generator/
	@kubectl apply -f kuber/test/result_viewer/
	@kubectl apply -f kuber/system/orchestrator/
	@kubectl apply -f kuber/system/flink/user/
	@kubectl apply -f kuber/system/grafana/
	@kubectl apply -f kuber/system/prometheus/
    ifeq ($(only_up), false)
		@make run_job
    endif

down:
	@kubectl delete namespace analytics || true

port:
    ifeq ($(service),greenplum)
		@kubectl port-forward svc/greenplum 5432:5432 -n analytics
    else ifeq ($(service),redis)
		@kubectl port-forward svc/redis 6379:6379 -n analytics
    else ifeq ($(service),minio)
		@kubectl port-forward svc/minio 9000:9000 9001:9001 -n analytics
    else ifeq ($(service),flink)
		@kubectl port-forward svc/pyflink-job-rest 8081:8081 -n analytics
    else ifeq ($(service),grafana)
		@kubectl port-forward svc/grafana 3000:3000 -n analytics
    else
		@kubectl port-forward svc/orchestrator 5000:5000 -n analytics
    endif

enter:
	@kubectl exec -n analytics -it $(pod) -- bash

get_pods:
	@kubectl get pods -n analytics

get_logs:
	@kubectl logs -n analytics $(pod)

get_description:
	@kubectl describe pod -n analytics $(pod)

view_operator_logs:
	@kubectl logs -f deployment/flink-kubernetes-operator -n default

view_results:
	@kubectl logs -f -n analytics -l app=result-viewer

generate_data:
	@kubectl delete job data-generator -n analytics && kubectl apply -f kuber/test/data_generator/

run_job: delete_job
	@kubectl apply -f kuber/system/flink/job.yaml

get_job_info:
	@kubectl describe flinkdeployment pyflink-job -n analytics

delete_job:
	@kubectl delete flinkdeployment pyflink-job -n analytics || true
