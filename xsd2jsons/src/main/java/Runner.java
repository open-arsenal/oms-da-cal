import java.io.*;
import java.net.*;
import java.nio.file.*;
import java.util.*;
import java.util.stream.*;
import org.w3c.dom.Node;
import xs.parser.*;
import xs.parser.v.*;

public final class Runner {

	public static final class AllElementParticles {

		public Object compute(final Object particle) {
			final List<Particle> ls = new ArrayList<>();
			final Deque<Particle> deque = new ArrayDeque<>();
			deque.add((Particle) particle);
			while (!deque.isEmpty()) {
				final Particle p = deque.pop();
				if (p.term() instanceof ModelGroup) {
					deque.addAll(((ModelGroup) p.term()).particles());
				} else {
					ls.add(p);
				}
			}
			return ls;
		}

	}

	public static final class Annotations {

		public String toString(final Object o) {
			if (o instanceof String) {
				return (String) o;
			} else if (o instanceof AnnotatedComponent) {
				final StringBuilder builder = new StringBuilder();
				for (final Annotation a : ((AnnotatedComponent) o).annotations()) {
					for (final Node u : a.userInformation()) {
						if (builder.length() != 0) {
							builder.append(" ");
						}
						builder.append(u.getTextContent());
					}
				}
				return builder.toString();
			}
			return null;
		}

		public String enumDoc(final SimpleType s, final int i) {
			final List<String> ls = new ArrayList<>();
			for (final ConstrainingFacet f : s.facets()) {
				for (final Annotation a : f.annotations()) {
					for (final Node u : a.userInformation()) {
						ls.add(u.getTextContent());
					}
				}
			}
			return ls.get(i);
		}

	}

	public static final class Descendant {

		public boolean check(final SimpleType base, final SimpleType s) {
			TypeDefinition t = s;
			do {
				if (t == base) {
					return true;
				}
			} while (t != null && (t = t.baseTypeDefinition()) != SimpleType.xsAnySimpleType());
			return false;
		}

	}

	public static void main(final String[] args) throws Exception {
		if (args.length != 1 && args.length != 2) {
			System.err.println("Usage: xsd2jsons <schema file> [output file]");
			System.exit(1);
		}
		final File schemaFile = new File(args[0]);
		final File outputFile;
		if (args.length == 2) {
			outputFile = new File(args[1]).getCanonicalFile();
			System.out.println("Using provided output file: " + outputFile);
		} else {
			final String schemaFileName = schemaFile.getName();
			final int idx = schemaFileName.lastIndexOf('.');
			final String fileName = (idx == -1 ? schemaFileName : schemaFileName.substring(0, idx)) + ".json";
			outputFile = new File(fileName).getCanonicalFile();
			System.out.println("Using default output file: " + outputFile);
		}
		final Schema schema = new Schema(schemaFile);
		final String[] schemaVersion = new String[1];
		Visitors.visit(schema, new DefaultVisitor() {
			@Override
			public void onSchema(final org.w3c.dom.Document d, final Schema s) {
				schemaVersion[0] = d.getDocumentElement().getAttribute("version");
			}
		});
		final StringBuilder sha256 = new StringBuilder();
		for (final byte b : java.security.MessageDigest.getInstance("SHA-256").digest(Files.readAllBytes(schemaFile.toPath()))) {
			sha256.append(String.format("%02x", b & 0xFF));
		}
		final horseshoe.TemplateLoader loader = new horseshoe.TemplateLoader();
		final Map<String, Object> m = new HashMap<>();
		m.put("outputFile", outputFile);
		m.put("schema", schema);
		m.put("schemaFile", schemaFile);
		m.put("schemaVersion", schemaVersion[0]);
		m.put("sha256", sha256.toString());
		m.put("AllElementParticles", new AllElementParticles());
		m.put("Annotations", new Annotations());
		m.put("ComplexType", ComplexType.class);
		m.put("Compositor", ModelGroup.Compositor.class);
		m.put("Descendant", new Descendant());
		m.put("Enumeration", ConstrainingFacet.Enumeration.class);
		m.put("Pattern", ConstrainingFacet.Pattern.class);
		m.put("MinLength", ConstrainingFacet.MinLength.class);
		m.put("MaxLength", ConstrainingFacet.MaxLength.class);
		m.put("Length", ConstrainingFacet.Length.class);
		m.put("MaxInclusive", ConstrainingFacet.MaxInclusive.class);
		m.put("MaxExclusive", ConstrainingFacet.MaxExclusive.class);
		m.put("MinInclusive", ConstrainingFacet.MinInclusive.class);
		m.put("MinExclusive", ConstrainingFacet.MinExclusive.class);
		m.put("FractionDigits", ConstrainingFacet.FractionDigits.class);
		m.put("ModelGroup", ModelGroup.class);
		m.put("SimpleType", SimpleType.class);
		final String jsonsTemplate = "jsonschema.U";
		System.out.println("Rendering schema template: " + jsonsTemplate);
		try (final InputStream templateStream = Runner.class.getResourceAsStream(jsonsTemplate);
				final Reader r = new InputStreamReader(templateStream);
				final Writer w = loader.load(r).render(m, new PrintWriter(System.err))) { }
	}

}
