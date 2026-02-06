-- DWD 层贷款订单合并
-- 源表: ods.pd_core_ad_01~04_loan_order
-- 目标表: tmp.dwd_loan_order
-- 主键: dwd_id (自增), 唯一索引: (id, app_tag)
-- 策略: INSERT IGNORE (重复跳过) 或 ON DUPLICATE KEY UPDATE

-- 使用 REPLACE INTO 代替 INSERT ... ON DUPLICATE KEY UPDATE
-- REPLACE = DELETE + INSERT，自动处理重复键
REPLACE INTO tmp.dwd_loan_order (
    id, app_tag,
    device_id, device_detail, device_ip, user_phone,
    max_loanable_amount, order_number, user_id, product_id, status,
    loan_amount, receive_amount, interest_amount, interest_type,
    service_fee, service_fee_type, taxes_fee, taxes_fee_type,
    other_fee, other_fee_type, overdue_fee_rate, interest_rate,
    service_fee_rate, taxes_fee_rate, other_fee_rate, loan_period_days,
    loan_instalments, instalment_type, instalment_period, ivr_task_id,
    risk_approval_id, loan_start_time, remark, position_data,
    lat, lng, create_time, update_time,
    manual_approval_required, risk_final_task_id, sms_batch_id,
    gid, client_real_ip
)
SELECT 
    id, 'Safe Mkopo' AS app_tag,
    device_id, device_detail, device_ip, user_phone,
    max_loanable_amount, order_number, user_id, product_id, status,
    loan_amount, receive_amount, interest_amount, interest_type,
    service_fee, service_fee_type, taxes_fee, taxes_fee_type,
    other_fee, other_fee_type, overdue_fee_rate, interest_rate,
    service_fee_rate, taxes_fee_rate, other_fee_rate, loan_period_days,
    loan_instalments, instalment_type, instalment_period, ivr_task_id,
    risk_approval_id, loan_start_time, remark, position_data,
    lat, lng, create_time, update_time,
    manual_approval_required, risk_final_task_id, sms_batch_id,
    gid, client_real_ip
FROM ods.pd_core_ad_01_loan_order
WHERE create_time >= '{{ data_interval_start }}' AND create_time < '{{ data_interval_end }}'

UNION ALL

SELECT 
    id, 'Flash Mkopo' AS app_tag,
    device_id, device_detail, device_ip, user_phone,
    max_loanable_amount, order_number, user_id, product_id, status,
    loan_amount, receive_amount, interest_amount, interest_type,
    service_fee, service_fee_type, taxes_fee, taxes_fee_type,
    other_fee, other_fee_type, overdue_fee_rate, interest_rate,
    service_fee_rate, taxes_fee_rate, other_fee_rate, loan_period_days,
    loan_instalments, instalment_type, instalment_period, ivr_task_id,
    risk_approval_id, loan_start_time, remark, position_data,
    lat, lng, create_time, update_time,
    manual_approval_required, risk_final_task_id, sms_batch_id,
    gid, client_real_ip
FROM ods.pd_core_ad_02_loan_order
WHERE create_time >= '{{ data_interval_start }}' AND create_time < '{{ data_interval_end }}'

UNION ALL

SELECT 
    id, 'Pesa Hello' AS app_tag,
    device_id, device_detail, device_ip, user_phone,
    max_loanable_amount, order_number, user_id, product_id, status,
    loan_amount, receive_amount, interest_amount, interest_type,
    service_fee, service_fee_type, taxes_fee, taxes_fee_type,
    other_fee, other_fee_type, overdue_fee_rate, interest_rate,
    service_fee_rate, taxes_fee_rate, other_fee_rate, loan_period_days,
    loan_instalments, instalment_type, instalment_period, ivr_task_id,
    risk_approval_id, loan_start_time, remark, position_data,
    lat, lng, create_time, update_time,
    manual_approval_required, risk_final_task_id, sms_batch_id,
    gid, client_real_ip
FROM ods.pd_core_ad_03_loan_order
WHERE create_time >= '{{ data_interval_start }}' AND create_time < '{{ data_interval_end }}'

UNION ALL

SELECT 
    id, 'Pesa Rahisi' AS app_tag,
    device_id, device_detail, device_ip, user_phone,
    max_loanable_amount, order_number, user_id, product_id, status,
    loan_amount, receive_amount, interest_amount, interest_type,
    service_fee, service_fee_type, taxes_fee, taxes_fee_type,
    other_fee, other_fee_type, overdue_fee_rate, interest_rate,
    service_fee_rate, taxes_fee_rate, other_fee_rate, loan_period_days,
    loan_instalments, instalment_type, instalment_period, ivr_task_id,
    risk_approval_id, loan_start_time, remark, position_data,
    lat, lng, create_time, update_time,
    manual_approval_required, risk_final_task_id, sms_batch_id,
    gid, client_real_ip
FROM ods.pd_core_ad_04_loan_order
WHERE create_time >= '{{ data_interval_start }}' AND create_time < '{{ data_interval_end }}';
