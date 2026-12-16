from pypdf import PdfWriter

writer = PdfWriter()

# Create a blank PDF page
writer.add_blank_page(width=300, height=300)

# Protect the PDF with a password
writer.encrypt("test123")

# Save the encrypted PDF
with open("encrypted_sample.pdf", "wb") as pdf_file:
    writer.write(pdf_file)

print("Encrypted PDF created successfully.")