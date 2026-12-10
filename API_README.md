# Solar Power Analytics – REST API Integration

**Course:** AIMLCZG549 – API-driven Cloud Native Solutions  
**University:** BITS Pilani  
**Assignment:** Assignment I

## 1. Objective

The API integration module retrieves application information from Prefect Cloud using its built-in REST APIs. The retrieved information is displayed through a Streamlit dashboard for monitoring the solar power analytics pipeline.

## 2. Technologies Used

- Python 3.11
- Prefect Cloud
- Requests
- Pandas
- Streamlit
- Postman
- GitHub

## 3. Implemented REST APIs

| API | Method | Endpoint |
|---|---|---|
| Get Flows | POST | /flows/filter |
| Get Deployments | POST | /deployments/filter |
| Get Flow Runs | POST | /flow_runs/filter |
| Get Task Runs | POST | /task_runs/filter |
| Get Logs | POST | /logs/filter |

Authentication is performed using a Prefect API key through Bearer Token authentication.

## 4. Local Setup

Install the required dependencies:

`pip install -r requirements.txt`

Authenticate with Prefect Cloud:

`prefect cloud login`

Select the appropriate workspace containing the solar power pipeline.

Run the API client:

`python api_client.py`

Run the Streamlit dashboard:

`streamlit run dashboard.py`

The dashboard is accessible at http://localhost:8501.

## 5. Dashboard Features

- Registered flow information
- Deployment and scheduling details
- Flow execution history
- Task execution status
- Pipeline activity logs
- API health and HTTP status verification
- Raw JSON response inspection

## 6. API Testing

Two Postman collections are provided:

- postman_collection.json
- postman_negative_tests.json

Import the collections into Postman and configure the base_url and api_key variables using the appropriate Prefect workspace credentials.

### Positive Testing

All five REST APIs were successfully executed, returning HTTP 200.

Four automated assertions were performed for each request:

- Successful HTTP status code
- Valid JSON response
- Array response structure
- Availability of records

Total automated tests: 20  
Passed: 20  
Failed: 0

### Negative Testing

| Test | Observed result |
|---|---|
| Invalid API key | Invalid authentication credentials |
| Invalid request body | HTTP 422 – Unprocessable Entity |

## 7. Cloud Deployment Instructions

The Streamlit application can be deployed using Streamlit Community Cloud.

Repository: bitspilanisem3APIdriven/apidriven

Application entry point: dashboard.py

Python version: 3.11

Configure PREFECT_API_URL and PREFECT_API_KEY as deployment secrets. Use credentials belonging to the intended Prefect workspace.

The API key must not be stored in the source code or committed to GitHub.

The Prefect pipeline execution infrastructure must be configured separately. Deploying the Streamlit dashboard alone does not execute the scheduled data pipeline.

## 8. Security

- Credentials are retrieved from Prefect configuration or environment settings.
- API authentication uses Bearer Tokens.
- Invalid credentials are rejected.
- Invalid request parameters are rejected.
- Confidential configuration files are excluded from version control.
- Dashboard access should be restricted to authorized users.

## 9. Contribution

- Implementation of five Prefect Cloud REST API integrations.
- Development of the Streamlit monitoring dashboard.
- Positive and negative API testing using Postman.
- Automated response validation.
- Documentation and deployment handover.

## 10. Results

The API integration and monitoring dashboard were successfully tested locally against Prefect Cloud. All 20 positive automated tests passed. The application is prepared for cloud deployment by the deployment team member.