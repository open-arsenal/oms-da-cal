module.exports = {
	pdf_options: {
		format: 'Letter',
		margin: '0.5in 0.5in 0.5in 0.5in',
		printBackground: true,
		displayHeaderFooter: true
	},
	highlight_style: 'googlecode',
	markdown_encoding: 'utf-8',
	stylesheet_encoding: 'utf-8',
	launch_options: {
		'executablePath': process.env.CHROME_BIN || null,
		'args': ['--no-sandbox', '--headless', '--disable-gpu']
	}
}
