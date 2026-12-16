# BloodBridge: Optimizing Blood Resources Using AWS EC2, DynamoDB, and IAM Integration

BloodBridge is a centralized web-based blood bank management system built with **Python + Flask**, **HTML templates (with embedded CSS and minimal JavaScript)**, **Nginx HTTPS gateway**, **Amazon EC2**, **Amazon DynamoDB**, and **AWS IAM Instance Profiles**.

## Repository Structure

```text
BloodBridge/
├── templates/
│   ├── base.html
│   ├── index.html
│   ├── login.html
│   ├── register.html
│   ├── dashboard.html
│   ├── inventory.html
│   ├── requests.html
│   ├── schedules.html
│   └── notifications.html
├── app.py                   # Single complete Flask + Boto3 backend
├── requirements.txt         # Python dependencies
├── .env.example             # Safe environment variable template
├── .gitignore               # Excludes .env, venv, keys, caches
├── iam-policy.json          # Least-privilege IAM policy template
├── nginx-bloodbridge.conf   # Nginx HTTPS reverse proxy config
├── bloodbridge.service      # systemd Gunicorn unit file
└── README.md
```

## AWS Services & Architecture

| Component | Role in BloodBridge | Required vs Optional |
|---|---|---|
| **Amazon EC2** | Hosts Python virtual environment, Gunicorn WSGI server (`127.0.0.1:8000`), and Nginx HTTPS gateway (`80`/`443`). | Mandatory |
| **Amazon DynamoDB** | Stores user profiles, blood inventory, blood requests, donor schedules, and emergency alerts with conditional/transactional writes and paginated queries/scans. | Mandatory |
| **AWS IAM Role (Instance Profile)** | Supplies temporary IMDSv2 credentials to Boto3 on EC2—zero hardcoded AWS access keys. | Mandatory |
| **Nginx HTTPS Gateway** | Terminates TLS 1.2/1.3, redirects HTTP (`80`) to HTTPS (`443`), enforces security headers, and forwards `X-Forwarded-*` headers to Flask `ProxyFix`. | Mandatory |
| **Amazon SNS** | Optional fan-out for non-PII emergency blood alerts when `SNS_TOPIC_ARN` is configured. Email subscribers must manually confirm their subscription before delivery; `sns:Publish` returning a MessageId only confirms SNS accepted the message. | Optional improvement |

## DynamoDB Schema (`AWS_REGION=us-east-1`, Tag: `Project=BloodBridge`)

1. **`bloodbridge_users`** — PK: `email` (`S`), GSI `role-index` (PK: `role` `S`)
2. **`bloodbridge_inventory`** — PK: `blood_group` (`S`)
3. **`bloodbridge_requests`** — PK: `request_id` (`S`), GSIs `requester_email-index` (PK: `requester_email` `S`) & `status-index` (PK: `status` `S`)
4. **`bloodbridge_schedules`** — PK: `schedule_id` (`S`), GSI `donor_email-index` (PK: `donor_email` `S`)
5. **`bloodbridge_notifications`** — PK: `notification_id` (`S`)

## Prerequisites

- AWS Account with permissions to create IAM policies/roles, EC2 instances, Security Groups, and DynamoDB tables.
- GitHub account for hosting your cloned/uploaded repository.
- EC2 Key Pair (`.pem`) and your public IP address for restricted SSH (`22`) access.

## Configuration (`.env`)

Flask and Gunicorn do **not** read `.env.example` automatically. On your EC2 host:

```bash
cp .env.example .env
chmod 600 .env
```

Generate a random secret key and update `.env`:

```bash
python3 -c "import secrets; print(secrets.token_hex(32))"
```

- **Restricted HTTP lab testing** (e.g., direct Gunicorn/Flask test on HTTP): set `SESSION_COOKIE_SECURE=false`.
- **Production Nginx HTTPS gateway** (ports `80`/`443`): set `SESSION_COOKIE_SECURE=true` and `USE_PROXY_FIX=true`.

## Deployment Summary (Amazon Linux 2023 EC2)

1. **Create IAM Policy & Role (`BloodBridgeEC2Role`)**: Replace `<AWS_REGION>` and `<AWS_ACCOUNT_ID>` in `iam-policy.json`, attach it to an EC2 role, and attach that instance profile to your EC2 instance.
2. **Provision EC2**:
   ```bash
   sudo dnf update -y
   sudo dnf install -y git python3 python3-pip nginx openssl
   sudo useradd --system --home /opt/bloodbridge --shell /sbin/nologin bloodbridge
   sudo mkdir -p /opt/bloodbridge
   sudo git clone https://github.com/<YOUR_USER>/BloodBridge.git /opt/bloodbridge
   cd /opt/bloodbridge
   sudo python3 -m venv /opt/bloodbridge/venv
   sudo /opt/bloodbridge/venv/bin/pip install --upgrade pip
   sudo /opt/bloodbridge/venv/bin/pip install -r /opt/bloodbridge/requirements.txt
   ```
3. **Configure `.env`, Initialize DynamoDB & Admin User**:
   ```bash
   sudo cp /opt/bloodbridge/.env.example /opt/bloodbridge/.env
   sudo nano /opt/bloodbridge/.env
   sudo chmod 600 /opt/bloodbridge/.env
   sudo chown -R bloodbridge:bloodbridge /opt/bloodbridge

   set -a && source /opt/bloodbridge/.env && set +a
   sudo -E -u bloodbridge /opt/bloodbridge/venv/bin/flask --app app init-db
   sudo -E -u bloodbridge /opt/bloodbridge/venv/bin/flask --app app create-admin
   # Optional synthetic sample data:
   sudo -E -u bloodbridge /opt/bloodbridge/venv/bin/flask --app app seed-demo
   ```
4. **Start Gunicorn (`systemd`) & Nginx HTTPS Gateway**:
   ```bash
   sudo cp /opt/bloodbridge/bloodbridge.service /etc/systemd/system/bloodbridge.service
   sudo systemctl daemon-reload
   sudo systemctl enable --now bloodbridge
   sudo systemctl status bloodbridge

   sudo mkdir -p /etc/ssl/bloodbridge
   sudo openssl req -x509 -nodes -days 365 -newkey rsa:2048 \
     -keyout /etc/ssl/bloodbridge/bloodbridge.key \
     -out /etc/ssl/bloodbridge/bloodbridge.crt \
     -subj "/C=US/ST=VA/L=Ashburn/O=BloodBridge/CN=bloodbridge.lab"
   sudo cp /opt/bloodbridge/nginx-bloodbridge.conf /etc/nginx/conf.d/bloodbridge.conf
   sudo nginx -t && sudo systemctl enable --now nginx
   ```
5. **Verify**:
   ```bash
   curl -k https://localhost/health
   ```
6. **Updating After Code Changes**:
   ```bash
   cd /opt/bloodbridge
   sudo -u bloodbridge git pull origin main
   sudo systemctl restart bloodbridge
   ```

## Troubleshooting

- **`Health check 503` / `AccessDeniedException`**: Ensure the EC2 IAM instance profile is attached, `<AWS_REGION>` and `<AWS_ACCOUNT_ID>` in `iam-policy.json` match your account, and `flask --app app init-db` has been run.
- **`400 Invalid or missing CSRF token` behind HTTPS**: Verify `SESSION_COOKIE_SECURE=true` only when accessing via `https://`, and ensure `nginx-bloodbridge.conf` passes `X-Forwarded-Proto $scheme`.
- **Gunicorn fails to start**: Check logs via `sudo journalctl -u bloodbridge -n 50 --no-pager` and verify `/opt/bloodbridge/.env` permissions (`bloodbridge:bloodbridge`, `0600`).

> **Cost Note:** AWS EC2, DynamoDB, data transfer, and SNS usage may incur charges depending on your AWS account tier and usage volume. Delete all project resources after completing your lab.
