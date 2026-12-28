select ticket_id, customer_id, order_id, issue_type, priority, created_at, resolved_at, resolution_days, status, satisfaction_score
from {{ source('silver', 'support_tickets') }}
