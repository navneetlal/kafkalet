package tlsutil

import (
	"bytes"
	"crypto/x509"
	"encoding/pem"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
)

// passwordEnv is the environment variable the truststore password is handed
// to keytool/openssl in. Command-line arguments are visible to every local
// user (ps); a process's environment is only readable by its owner.
const passwordEnv = "KAFKALET_TRUSTSTORE_PASSWORD"

// LoadTruststore reads the certificates of a JKS or PKCS12 truststore into a
// cert pool. It uses the Java keytool if available, otherwise (PKCS12 only)
// openssl. Everything stays in memory: no temporary files are written.
func LoadTruststore(truststorePath, truststorePassword string) (*x509.CertPool, error) {
	pemData, err := TruststoreToPEM(truststorePath, truststorePassword)
	if err != nil {
		return nil, err
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pemData) {
		return nil, fmt.Errorf("no valid certificates in truststore %s", truststorePath)
	}
	return pool, nil
}

// TruststoreToPEM converts a JKS or PKCS12 truststore to PEM-encoded
// certificates, in memory.
func TruststoreToPEM(truststorePath, truststorePassword string) ([]byte, error) {
	if truststorePath == "" {
		return nil, fmt.Errorf("truststore path is required")
	}
	if truststorePassword == "" {
		return nil, fmt.Errorf("truststore password is required")
	}

	ext := strings.ToLower(filepath.Ext(truststorePath))

	// Try keytool first (works with JKS and PKCS12)
	pemData, err := convertWithKeytool(truststorePath, truststorePassword)
	if err == nil {
		return pemData, nil
	}

	// Fall back to openssl (works with PKCS12)
	if ext == ".p12" || ext == ".pkcs12" {
		pemData, err = convertWithOpenSSL(truststorePath, truststorePassword)
		if err == nil {
			return pemData, nil
		}
	}

	return nil, fmt.Errorf("failed to convert truststore: %w", err)
}

// withPassword runs cmd with the truststore password in its environment.
func withPassword(cmd *exec.Cmd, password string) *exec.Cmd {
	cmd.Env = append(os.Environ(), passwordEnv+"="+password)
	return hideConsoleWindow(cmd)
}

// convertWithKeytool uses Java keytool to export certificates from truststore.
func convertWithKeytool(truststorePath, password string) ([]byte, error) {
	// Detect truststore type
	storeType := "JKS"
	ext := strings.ToLower(filepath.Ext(truststorePath))
	if ext == ".p12" || ext == ".pkcs12" {
		storeType = "PKCS12"
	}

	// List all aliases in the truststore
	listCmd := withPassword(exec.Command("keytool", "-list", "-keystore", truststorePath,
		"-storepass:env", passwordEnv, "-storetype", storeType), password)
	output, err := listCmd.CombinedOutput()
	if err != nil {
		outputStr := string(output)
		if strings.Contains(outputStr, "password") || strings.Contains(outputStr, "Keystore was tampered") {
			return nil, fmt.Errorf("incorrect truststore password")
		}
		if strings.Contains(outputStr, "was not found") {
			return nil, fmt.Errorf("truststore file not found")
		}
		return nil, fmt.Errorf("truststore read error (check file and password)")
	}

	// Parse aliases from output
	aliases := parseKeytoolAliases(string(output))
	if len(aliases) == 0 {
		return nil, fmt.Errorf("no certificates found in truststore")
	}

	// Export each certificate
	var out bytes.Buffer
	for _, alias := range aliases {
		certCmd := withPassword(exec.Command("keytool", "-exportcert", "-keystore", truststorePath,
			"-storepass:env", passwordEnv, "-storetype", storeType, "-alias", alias, "-rfc"), password)
		certOut, err := certCmd.Output()
		if err != nil {
			return nil, fmt.Errorf("certificate export error from truststore")
		}
		appendCertificates(&out, certOut)
	}

	if out.Len() == 0 {
		return nil, fmt.Errorf("no valid certificates exported")
	}
	return out.Bytes(), nil
}

// convertWithOpenSSL uses openssl to convert PKCS12 to PEM (written to stdout).
func convertWithOpenSSL(truststorePath, password string) ([]byte, error) {
	cmd := withPassword(exec.Command("openssl", "pkcs12", "-in", truststorePath, "-nokeys",
		"-passin", "env:"+passwordEnv), password)
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	if err := cmd.Run(); err != nil {
		outputStr := stderr.String()
		if strings.Contains(outputStr, "password") || strings.Contains(outputStr, "incorrect") {
			return nil, fmt.Errorf("incorrect truststore password")
		}
		return nil, fmt.Errorf("truststore read error (check file and password)")
	}
	var out bytes.Buffer
	appendCertificates(&out, stdout.Bytes())
	if out.Len() == 0 {
		return nil, fmt.Errorf("no valid certificates exported")
	}
	return out.Bytes(), nil
}

// appendCertificates copies the CERTIFICATE blocks of data to out.
func appendCertificates(out *bytes.Buffer, data []byte) {
	for {
		block, rest := pem.Decode(data)
		if block == nil {
			return
		}
		if block.Type == "CERTIFICATE" {
			_ = pem.Encode(out, block)
		}
		data = rest
	}
}

// parseKeytoolAliases extracts certificate aliases from keytool -list output.
func parseKeytoolAliases(output string) []string {
	var aliases []string
	lines := strings.Split(output, "\n")

	for _, line := range lines {
		line = strings.TrimSpace(line)
		// Look for lines like: "aliasname, Jul 15, 2024, trustedCertEntry,"
		if strings.Contains(line, ",") {
			parts := strings.Split(line, ",")
			if len(parts) > 0 {
				alias := strings.TrimSpace(parts[0])
				if alias != "" && !strings.HasPrefix(alias, "#") {
					aliases = append(aliases, alias)
				}
			}
		}
	}

	return aliases
}

// LoadTruststorePEM loads certificates from a PEM file (e.g. a CA certificate).
func LoadTruststorePEM(pemPath string) (*x509.CertPool, error) {
	pemData, err := os.ReadFile(pemPath)
	if err != nil {
		return nil, fmt.Errorf("read truststore pem: %w", err)
	}

	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pemData) {
		return nil, fmt.Errorf("no valid certificates in %s", pemPath)
	}

	return pool, nil
}
