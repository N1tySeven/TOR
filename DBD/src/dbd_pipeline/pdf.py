"""A batch-owned Chromium process, with an isolated context per report."""
from pathlib import Path
from dbd_search import render_printable_html
from html_to_pdf import find_browser_executable, PdfConversionError


class SharedPdfRenderer:
    def __init__(self):
        self.browser = None
        self._playwright = None

    def __enter__(self):
        from playwright.sync_api import sync_playwright
        executable = find_browser_executable()
        self._playwright = sync_playwright().start()
        try:
            self.browser = self._playwright.chromium.launch(
                executable_path=str(executable), headless=True,
                args=['--disable-gpu'], timeout=60000,
            )
        except BaseException:
            self._playwright.stop()
            self._playwright = None
            raise
        return self

    def __exit__(self, *exc):
        try:
            if self.browser is not None: self.browser.close()
        finally:
            if self._playwright is not None: self._playwright.stop()

    def __call__(self, raw, directory):
        if self.browser is None or not self.browser.is_connected():
            raise PdfConversionError('Batch PDF browser is not connected')
        destination = Path(directory) / 'profile.pdf'
        temporary = destination.with_suffix('.pdf.tmp')
        context = self.browser.new_context()
        try:
            # Templates are self-contained; no network needed for report rendering.
            context.route('**/*', lambda route: route.abort())
            page = context.new_page()
            page.set_default_timeout(60000)
            page.emulate_media(media='print')
            page.set_content(render_printable_html(raw), wait_until='load')
            page.evaluate('document.fonts.ready')
            payload = page.pdf(format='A4', prefer_css_page_size=True,
                               display_header_footer=False, print_background=True)
            if not payload.startswith(b'%PDF-'): raise PdfConversionError('Invalid PDF output')
            temporary.write_bytes(payload)
            temporary.replace(destination)
        finally:
            temporary.unlink(missing_ok=True)
            context.close()
