package kz.tasktracker.model;

public enum TaskStatus {
    TODO((short) 1),
    IN_PROGRESS((short) 2),
    DONE((short) 3),
    ARCHIVED((short) 4);

    private final short code;

    TaskStatus(short code) {
        this.code = code;
    }

    public short getCode() {
        return code;
    }

    public static TaskStatus fromCode(short code) {
        for (TaskStatus s : values()) {
            if (s.code == code) {
                return s;
            }
        }
        throw new IllegalArgumentException("Unknown TaskStatus code: " + code);
    }

    public static TaskStatus fromName(String name) {
        return TaskStatus.valueOf(name.trim().toUpperCase());
    }
}
