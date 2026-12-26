# Security & RGPD — Supply Chain Decision Intelligence Platform

## 1. Objective

This document describes the security mechanisms and personal data protection practices implemented in the Supply Chain Decision Intelligence Platform.

The objective is to protect credentials, restrict database access and identify personal data requiring additional protection.

## 2. Secrets Management

Sensitive credentials are stored in environment variables and loaded through Python dotenv.

The `.env` file is excluded from Git using `.gitignore`.

Protected configuration variables include:

- SERVING_DB_PASSWORD
- SUPERSET_SECRET_KEY
- SUPERSET_META_PASSWORD

Credentials must never be committed to the repository or hardcoded in application source code.

## 3. PostgreSQL Security

The serving database uses a dedicated PostgreSQL account.

Database configuration is centralized in:

`serving/postgres/config.py`

The initialization script:

`serving/postgres/sql/01_init.sql`

includes:

`REVOKE CREATE ON SCHEMA public FROM PUBLIC;`

This restricts public schema creation privileges.

## 4. Superset Security

Superset uses environment variables for its secret key and metadata database password.

Configuration:
- `serving/superset/superset_config.py`

The secret key protects application security mechanisms and must remain confidential.

## 5. Personal Data Protection

The platform processes e-commerce data that may contain personal information, including:

- Customer identifiers.
- Customer addresses and geographical information.
- Order-related information.
- Contact information when present in source datasets.

Personal data should only be accessible to authorized users and should not be unnecessarily exposed in analytical dashboards.

## 6. Data Minimization

Analytical datasets should contain only attributes required for business intelligence and machine learning.

Direct personal identifiers should be excluded from dashboards whenever they are not required.

Pseudonymization and anonymization should be applied where appropriate.

## 7. Data Retention

Historical and operational data should have documented retention periods.

Retention and deletion procedures must be defined according to business requirements and applicable data protection regulations.

## 8. Security Limitations and Future Improvements

The following controls require additional verification or implementation:

- Formal role-based access control.
- Encryption at rest and in transit.
- Personal data masking or pseudonymization.
- Automated retention and deletion policies.
- Access auditing.
- Backup protection and recovery procedures.

## 9. Regulatory Considerations

The platform considers the principles of data minimization, purpose limitation, confidentiality and storage limitation.

A complete GDPR compliance assessment requires additional organizational and technical controls.

## 10. Conclusion

The platform implements basic security practices through environment-based secret management and PostgreSQL privilege restrictions.

Additional controls are identified to strengthen personal data protection and support applicable regulatory requirements.