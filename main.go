package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"sync"
	"time"

	k8sErrors "k8s.io/apimachinery/pkg/api/errors"

	"gopkg.in/yaml.v2"
	admissionv1 "k8s.io/api/admission/v1"
	batchv1 "k8s.io/api/batch/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
)

var (
	clientset *kubernetes.Clientset
	config    *rest.Config
	mu        sync.Mutex // Mutex to prevent race conditions
    lastJobCreationTime time.Time
    cooldownPeriod = 5 * time.Minute
)

func triggerNodeCleanerJob() error {
    mu.Lock()
    defer mu.Unlock()

    log.Println("Entering triggerNodeCleanerJob function")

    jobs, err := clientset.BatchV1().Jobs("microcore").List(context.TODO(), metav1.ListOptions{
        LabelSelector: "app=node-cleaner",
    })
    if err != nil {
        log.Printf("Error listing jobs: %v", err)
        return fmt.Errorf("failed to list jobs: %v", err)
    }

    log.Printf("Found %d existing node-cleaner jobs", len(jobs.Items))

    if err := cleanupCompletedJobs(jobs); err != nil {
        log.Printf("Error cleaning up completed jobs: %v", err)
        return fmt.Errorf("failed to cleanup completed jobs: %v", err)
    }

    activeJob := getActiveJob(jobs)
    if activeJob != nil {
        log.Println("An active node-cleaner job is already running. Skipping job creation.")
        return nil
    }

    log.Println("Attempting to create a new node-cleaner job")

    configMap, err := clientset.CoreV1().ConfigMaps("microcore").Get(context.TODO(), "node-cleaner-template", metav1.GetOptions{})
    if err != nil {
        log.Printf("Error getting ConfigMap: %v", err)
        return fmt.Errorf("failed to get ConfigMap: %v", err)
    }

    jobTemplateYAML, ok := configMap.Data["job-template.yaml"]
    if !ok {
        log.Println("Job template not found in ConfigMap")
        return fmt.Errorf("job template not found in ConfigMap")
    }

    var jobTemplate batchv1.Job
    if err := yaml.Unmarshal([]byte(jobTemplateYAML), &jobTemplate); err != nil {
        log.Printf("Error parsing job template: %v", err)
        return fmt.Errorf("failed to parse job template: %v", err)
    }

    newJob := createNewJob(jobTemplate)
    jobName := fmt.Sprintf("node-cleaner-%d", time.Now().Unix())
    newJob.ObjectMeta.Name = jobName

    createdJob, err := clientset.BatchV1().Jobs("microcore").Create(context.TODO(), newJob, metav1.CreateOptions{})
    if err != nil {
        if k8sErrors.IsAlreadyExists(err) {
            log.Println("A node-cleaner job was just created. Skipping duplicate creation.")
            return nil
        }
        log.Printf("Error creating new Job: %v", err)
        return fmt.Errorf("failed to create new Job: %v", err)
    }

    log.Printf("Node-cleaner job '%s' created successfully", createdJob.Name)
    return nil
}

func getActiveJob(jobs *batchv1.JobList) *batchv1.Job {
    for _, job := range jobs.Items {
        if job.Status.Active > 0 || (job.Status.StartTime != nil && job.Status.CompletionTime == nil) {
            return &job
        }
    }
    return nil
}

func cleanupCompletedJobs(jobs *batchv1.JobList) error {
    for _, job := range jobs.Items {
        if job.Status.Succeeded > 0 || job.Status.Failed > 0 {
            log.Printf("Deleting completed or failed job: %s", job.Name)
            deletePolicy := metav1.DeletePropagationBackground
            deleteOptions := metav1.DeleteOptions{
                PropagationPolicy: &deletePolicy,
            }
            if err := clientset.BatchV1().Jobs("microcore").Delete(context.TODO(), job.Name, deleteOptions); err != nil {
                return fmt.Errorf("failed to delete job %s: %v", job.Name, err)
            }
        }
    }
    return nil
}

func createNewJob(jobTemplate batchv1.Job) *batchv1.Job {
    newJob := &batchv1.Job{
        ObjectMeta: metav1.ObjectMeta{
            GenerateName: "node-cleaner-",
            Namespace:    "microcore",
            Labels: map[string]string{
                "app": "node-cleaner",
            },
        },
        Spec: jobTemplate.Spec,
    }

    if newJob.Spec.Template.Spec.RestartPolicy == "" {
        newJob.Spec.Template.Spec.RestartPolicy = "Never"
    }

    if newJob.Spec.Template.Spec.ServiceAccountName == "" {
        newJob.Spec.Template.Spec.ServiceAccountName = "node-cleaner-sa"
    }

    backoffLimit := int32(3)
    newJob.Spec.BackoffLimit = &backoffLimit // Retry up to 3 times

    return newJob
}

func isNodeCleanerJobRunning() (bool, error) {
    jobs, err := clientset.BatchV1().Jobs("microcore").List(context.TODO(), metav1.ListOptions{
        LabelSelector: "app=node-cleaner",
    })
    if err != nil {
        return false, fmt.Errorf("failed to list jobs: %v", err)
    }

    return getActiveJob(jobs) != nil, nil
}

func handleMutate(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		httpError(w, "Error reading body", http.StatusBadRequest, err)
		return
	}

	admissionReview := admissionv1.AdmissionReview{}
	if err := json.Unmarshal(body, &admissionReview); err != nil {
		httpError(w, "Error parsing admission review", http.StatusBadRequest, err)
		return
	}

	if err := processNodes(); err != nil {
		httpError(w, "Error processing nodes", http.StatusInternalServerError, err)
		return
	}

	admissionResponse := admissionv1.AdmissionResponse{
		UID:     admissionReview.Request.UID,
		Allowed: true,
	}

	responseAdmissionReview := admissionv1.AdmissionReview{
		TypeMeta: admissionReview.TypeMeta,
		Response: &admissionResponse,
	}

	if err := sendResponse(w, responseAdmissionReview); err != nil {
		httpError(w, "Error encoding response", http.StatusInternalServerError, err)
	}
}

func processNodes() error {
    nodes, err := clientset.CoreV1().Nodes().List(context.TODO(), metav1.ListOptions{})
    if err != nil {
        return fmt.Errorf("error listing nodes: %v", err)
    }

    log.Printf("Current node count: %d", len(nodes.Items))

    if len(nodes.Items) > 2 {
        log.Println("More than two nodes detected. Checking for existing node-cleaner job.")

        jobRunning, err := isNodeCleanerJobRunning()
        if err != nil {
            log.Printf("Error checking for running node-cleaner job: %v", err)
            return fmt.Errorf("error checking for running node-cleaner job: %v", err)
        }

        log.Printf("Is node-cleaner job running? %v", jobRunning)

        if !jobRunning {
            if time.Since(lastJobCreationTime) < cooldownPeriod {
                log.Printf("Cooldown period not elapsed. Skipping job creation. Time since last job: %v", time.Since(lastJobCreationTime))
                return nil
            }

            log.Println("No node-cleaner job running and cooldown period elapsed. Triggering new job.")
            err := triggerNodeCleanerJob()
            if err != nil {
                log.Printf("Error triggering node-cleaner job: %v", err)
                return fmt.Errorf("error triggering node-cleaner job: %v", err)
            }
            lastJobCreationTime = time.Now()
            log.Println("Node-cleaner job triggered successfully")
        } else {
            log.Println("Node-cleaner job is already running. Skipping job creation.")
        }
    } else {
        log.Println("Two or fewer nodes detected. No action needed.")
    }
    return nil
}
func sendResponse(w http.ResponseWriter, responseAdmissionReview admissionv1.AdmissionReview) error {
	resp, err := json.Marshal(responseAdmissionReview)
	if err != nil {
		return fmt.Errorf("error encoding response: %v", err)
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	w.Write(resp)
	return nil
}

func httpError(w http.ResponseWriter, message string, status int, err error) {
	log.Printf("%s: %v", message, err)
	http.Error(w, message, status)
}

func main() {
	var err error
	// Create Kubernetes client
	config, err = rest.InClusterConfig()
	if err != nil {
		log.Fatalf("Failed to create in-cluster config: %v", err)
	}

	clientset, err = kubernetes.NewForConfig(config)
	if err != nil {
		log.Fatalf("Failed to create Kubernetes client: %v", err)
	}

	// Set up HTTP server
	http.HandleFunc("/mutate", handleMutate)
	log.Printf("Starting webhook server on port 8443")
	log.Fatal(http.ListenAndServeTLS(":8443", "/certs/tls.crt", "/certs/tls.key", nil))
}