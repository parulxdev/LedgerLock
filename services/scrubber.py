import re

def redact_pii(text):
    """
    Scans a string for sensitive information (Indian phone numbers, emails)
    and redacts them before database insertion.
    """
    # Pattern for 10-digit mobile numbers
    phone_pattern = r'\b[6-9]\d{9}\b'
    # Pattern for basic email addresses
    email_pattern = r'\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Z|a-z]{2,}\b'
    
    redacted_text = re.sub(phone_pattern, '[REDACTED_PHONE]', text)
    redacted_text = re.sub(email_pattern, '[REDACTED_EMAIL]', redacted_text)
    
    return redacted_text

# Example usage for testing:
if __name__ == "__main__":
    raw_data = "Transfer to 9876543210 for account associated with user@example.com"
    clean_data = redact_pii(raw_data)
    print(f"Original: {raw_data}")
    print(f"Scrubbed: {clean_data}")