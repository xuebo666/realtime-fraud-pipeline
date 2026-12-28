select * from (values
    ('TRANSFER', true,  'Money sent to another customer account'),
    ('CASH_OUT', true,  'Withdrawal through a merchant/agent'),
    ('PAYMENT',  false, 'Payment to a merchant'),
    ('CASH_IN',  false, 'Deposit through a merchant/agent'),
    ('DEBIT',    false, 'Transfer to a bank account')
) as t(type, is_risky_type, description)
-- is_risky_type: in PaySim, fraud only ever occurs in TRANSFER and CASH_OUT.
