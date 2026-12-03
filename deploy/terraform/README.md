# AWS Terraform demo (optional)

Provision an S3 bucket for encrypted, versioned **export artifacts**. This is **not** a deployment of the control plane, Kubernetes, Airflow, OpenLineage, or its worker. The Terraform AWS provider needs AWS credentials that you configure locally. Terraform can incur real cloud costs.

```bash
cd deploy/terraform
terraform init
terraform plan -var='bucket_name=your-globally-unique-sentinel-audit-bucket'
terraform apply -var='bucket_name=your-globally-unique-sentinel-audit-bucket'
```

Do not commit `.tfstate`, credentials, `.tfvars` containing secrets or AWS keys. You must separately implement credentialed export if you want Sentinel artifacts in this bucket; the local pipeline currently writes to the local controlled data directory. `terraform destroy` cleans up only when the bucket is empty.
