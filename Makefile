build:
	mvn -q compile

run:
	mvn -q exec:java -Dexec.mainClass="Tema1" -Dexec.args="$(ARGS)"

clean:
	mvn -q clean
	rm -f *.class