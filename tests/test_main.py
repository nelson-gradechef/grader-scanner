from grader_scanner.main import main

def test_main(capsys):
    main()
    captured = capsys.readouterr()
    assert "Hello from grader-scanner!" in captured.out
